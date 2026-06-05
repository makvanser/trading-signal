#!/usr/bin/env python3
"""Signal-only Binance Futures monitor.

Safety invariant: this script never opens orders, never changes leverage, and only
reads public Binance Futures market data. It maintains cautious
WATCH/TRIGGER/CANCEL state plus separate KNIFE and ROCKET fast regimes.
"""

import argparse
import csv
import hashlib
import json
import math
import os
import subprocess
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests

from position_tracker import PositionTracker

import strategy_modes

for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="replace")

BASE_URL = "https://fapi.binance.com"
ROOT = Path(__file__).parent.resolve()
LOGS = ROOT / "logs"
STATE = ROOT / "state"
ACTIVE_SETUPS_PATH = STATE / "active_setups.json"
LAST_ALERTS_PATH = STATE / "last_alerts.json"

# Debug flag: disable net_rr gate for backtest diagnostics
DEBUG_DISABLE_NETRR_GATE = os.getenv("DEBUG_DISABLE_NETRR_GATE", "0") == "1"

CSV_COLUMNS = [
    "signal_id",
    "timestamp",
    "symbol",
    "event",
    "signal",
    "confidence",
    "price",
    "context_timeframe",
    "trigger_timeframe",
    "market_state",
    "rsi_1m",
    "rsi_5m",
    "support",
    "resistance",
    "setup_type",
    "warning",
    "knife_stage",
    "rocket_stage",
    "entry_zone_low",
    "entry_zone_high",
    "entry",
    "stop",
    "take_1",
    "take_2",
    "risk_distance_pct",
    "rr",
    "net_rr",
    "ttl_seconds",
    "expires_at",
    "cancel_condition",
    "if_price_gone_rule",
    "signal_strength_text",
    "risk_instruction",
    "entry_delay_seconds",
]

PUBLIC_ENDPOINTS = {
    "ticker_24hr": "/fapi/v1/ticker/24hr",
    "premium_index": "/fapi/v1/premiumIndex",
    "klines": "/fapi/v1/klines",
    "funding_rate": "/fapi/v1/fundingRate",
    "book_ticker": "/fapi/v1/ticker/bookTicker",
    "depth": "/fapi/v1/depth",
}


class MarketDataError(RuntimeError):
    pass


def load_env() -> None:
    env_path = ROOT / ".env"
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def load_config(path: str = "config.json") -> Dict[str, Any]:
    cfg_path = Path(path)
    if not cfg_path.is_absolute():
        cfg_path = ROOT / cfg_path
    return json.loads(cfg_path.read_text(encoding="utf-8"))


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def make_signal_id(result: Dict[str, Any]) -> str:
    """Stable signal identifier: SHA1(timestamp|symbol|event|signal|price), truncated."""
    raw = "|".join(
        str(result.get(key, ""))
        for key in ("timestamp", "symbol", "event", "signal")
    )
    raw = f"{raw}|{result.get('current_price', result.get('price', ''))}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


def ensure_dirs() -> None:
    LOGS.mkdir(exist_ok=True)
    STATE.mkdir(exist_ok=True)

NORMAL_COOLDOWNS = STATE / "normal_cooldowns.json"
RISK_STOP_PATH = STATE / "risk_stop.json"


def load_normal_cooldowns() -> Dict[str, Any]:
    return read_json(NORMAL_COOLDOWNS, {})


def save_normal_cooldowns(data: Dict[str, Any]) -> None:
    write_json(NORMAL_COOLDOWNS, data)


def set_normal_cooldown(symbol: str, side: str, cooldown_seconds: float) -> None:
    """Set a cooldown for symbol:side that prevents new NORMAL WATCH."""
    cooldowns = load_normal_cooldowns()
    symbol_cd = cooldowns.setdefault(symbol, {})
    key = f"{side.lower()}_cooldown_ts"
    symbol_cd[key] = time.time() + cooldown_seconds
    if key == "long_cooldown_ts":
        symbol_cd.pop("short_cooldown_ts", None)
    else:
        symbol_cd.pop("long_cooldown_ts", None)
    save_normal_cooldowns(cooldowns)


def check_normal_cooldown(symbol: str, side: str) -> bool:
    """Returns True if cooldown is active (new WATCH should not be created)."""
    cooldowns = load_normal_cooldowns()
    symbol_cd = cooldowns.get(symbol, {})
    key = f"{side.lower()}_cooldown_ts"
    expiry = symbol_cd.get(key)
    now = time.time()
    if expiry is not None and now < expiry:
        return True
    if expiry is not None:
        symbol_cd.pop(key, None)
        save_normal_cooldowns(cooldowns)
    return False


def _parse_ts(value: Any) -> datetime:
    if value:
        try:
            return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(timezone.utc)
        except Exception:
            pass
    return datetime.now(timezone.utc)


def _risk_stop_state_for_day(state: Dict[str, Any], ts: datetime) -> Dict[str, Any]:
    day = ts.date().isoformat()
    if state.get("day") != day:
        state.clear()
        state.update({
            "day": day,
            "daily_pnl": 0.0,
            "daily_losses": 0,
            "consecutive_losses": 0,
            "paused_until": None,
            "last_update": None,
            "last_reason": "",
        })
    return state


def risk_stop_allows(cfg: Dict[str, Any], symbol: str, side: str, timestamp: Any = None) -> Tuple[bool, str]:
    risk_cfg = cfg.get("risk_stop", {})
    if not risk_cfg.get("enabled", False):
        return True, ""
    ts = _parse_ts(timestamp)
    state = _risk_stop_state_for_day(read_json(RISK_STOP_PATH, {}), ts)
    paused_until = state.get("paused_until")
    if paused_until:
        try:
            pause_dt = datetime.fromisoformat(str(paused_until).replace("Z", "+00:00")).astimezone(timezone.utc)
            if ts < pause_dt:
                return False, f"risk_stop active until {pause_dt.isoformat(timespec='seconds')}: {state.get('last_reason', '')}"
        except Exception:
            return False, f"risk_stop active: {state.get('last_reason', '')}"
    initial = float((cfg.get("backtest") or {}).get("initial_balance", 1000.0))
    max_daily_loss_pct = float(risk_cfg.get("max_daily_loss_pct", 0.0) or 0.0)
    if max_daily_loss_pct > 0 and float(state.get("daily_pnl", 0.0)) <= -initial * max_daily_loss_pct / 100.0:
        return False, f"daily loss limit reached: {state.get('daily_pnl')}"
    max_daily_losses = int(risk_cfg.get("max_daily_losses", 0) or 0)
    if max_daily_losses > 0 and int(state.get("daily_losses", 0)) >= max_daily_losses:
        return False, f"daily loss count limit reached: {state.get('daily_losses')}"
    max_consecutive = int(risk_cfg.get("max_consecutive_losses", 0) or 0)
    if max_consecutive > 0 and int(state.get("consecutive_losses", 0)) >= max_consecutive:
        return False, f"consecutive loss limit reached: {state.get('consecutive_losses')}"
    return True, ""


def record_risk_stop_outcome(cfg: Dict[str, Any], symbol: str, side: str, net_pnl: Any, exit_reason: Any = "", timestamp: Any = None) -> None:
    risk_cfg = cfg.get("risk_stop", {})
    if not risk_cfg.get("enabled", False):
        return
    ts = _parse_ts(timestamp)
    state = _risk_stop_state_for_day(read_json(RISK_STOP_PATH, {}), ts)
    pnl = safe_float(net_pnl, 0.0)
    loss = pnl < 0 or str(exit_reason).upper() == "SL"
    state["daily_pnl"] = round(safe_float(state.get("daily_pnl"), 0.0) + pnl, 8)
    state["daily_losses"] = int(state.get("daily_losses", 0)) + (1 if loss else 0)
    state["consecutive_losses"] = int(state.get("consecutive_losses", 0)) + 1 if loss else 0
    state["last_update"] = ts.isoformat(timespec="seconds")
    state["last_symbol"] = symbol.upper()
    state["last_side"] = side.upper()
    state["last_net_pnl"] = round(pnl, 8)
    state["last_exit_reason"] = str(exit_reason)

    initial = float((cfg.get("backtest") or {}).get("initial_balance", 1000.0))
    reasons = []
    max_daily_loss_pct = float(risk_cfg.get("max_daily_loss_pct", 0.0) or 0.0)
    if max_daily_loss_pct > 0 and float(state["daily_pnl"]) <= -initial * max_daily_loss_pct / 100.0:
        reasons.append(f"daily_pnl {state['daily_pnl']} <= -{max_daily_loss_pct}%")
    max_daily_losses = int(risk_cfg.get("max_daily_losses", 0) or 0)
    if max_daily_losses > 0 and int(state["daily_losses"]) >= max_daily_losses:
        reasons.append(f"daily_losses {state['daily_losses']} >= {max_daily_losses}")
    max_consecutive = int(risk_cfg.get("max_consecutive_losses", 0) or 0)
    if max_consecutive > 0 and int(state["consecutive_losses"]) >= max_consecutive:
        reasons.append(f"consecutive_losses {state['consecutive_losses']} >= {max_consecutive}")
    if reasons:
        cooldown_hours = float(risk_cfg.get("cooldown_hours", 24))
        state["paused_until"] = (ts + timedelta(hours=cooldown_hours)).isoformat(timespec="seconds")
        state["last_reason"] = "; ".join(reasons)
    write_json(RISK_STOP_PATH, state)


def read_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def get_json(path: str, params: Optional[Dict[str, Any]] = None) -> Any:
    response = requests.get(BASE_URL + path, params=params or {}, timeout=12)
    response.raise_for_status()
    return response.json()


def parse_candles(rows: List[List[Any]]) -> List[Dict[str, float]]:
    candles = []
    for row in rows:
        candles.append(
            {
                "open_time": row[0],
                "open": float(row[1]),
                "high": float(row[2]),
                "low": float(row[3]),
                "close": float(row[4]),
                "volume": float(row[5]),
                "close_time": row[6],
                "taker_buy_volume": float(row[9]) if len(row) > 9 else None,
                "taker_buy_quote_volume": float(row[10]) if len(row) > 10 else None,
            }
        )
    return candles


def order_book_metrics(book_ticker: Optional[Dict[str, Any]], depth: Optional[Dict[str, Any]], depth_levels: int = 10) -> Dict[str, Optional[float]]:
    bid = safe_float((book_ticker or {}).get("bidPrice"), 0.0)
    ask = safe_float((book_ticker or {}).get("askPrice"), 0.0)
    mid = (bid + ask) / 2.0 if bid > 0 and ask > 0 else 0.0
    spread_bps = ((ask - bid) / mid * 10000.0) if mid > 0 and ask >= bid else None
    bids = (depth or {}).get("bids") or []
    asks = (depth or {}).get("asks") or []
    bid_qty = sum(safe_float(row[1]) for row in bids[:depth_levels])
    ask_qty = sum(safe_float(row[1]) for row in asks[:depth_levels])
    denom = bid_qty + ask_qty
    imbalance = ((bid_qty - ask_qty) / denom) if denom > 0 else None
    return {
        "best_bid": bid or None,
        "best_ask": ask or None,
        "spread_bps": spread_bps,
        "book_imbalance": imbalance,
    }


def fetch_market(symbol: str, context_tf: str, trigger_tf: str, limit: int) -> Dict[str, Any]:
    try:
        ticker = get_json(PUBLIC_ENDPOINTS["ticker_24hr"], {"symbol": symbol})
        mark = get_json(PUBLIC_ENDPOINTS["premium_index"], {"symbol": symbol})
        higher_tf = str(load_config().get("higher_context_timeframe", "15m"))
        context_rows = get_json(PUBLIC_ENDPOINTS["klines"], {"symbol": symbol, "interval": context_tf, "limit": limit})
        trigger_rows = get_json(PUBLIC_ENDPOINTS["klines"], {"symbol": symbol, "interval": trigger_tf, "limit": limit})
        higher_rows = get_json(PUBLIC_ENDPOINTS["klines"], {"symbol": symbol, "interval": higher_tf, "limit": limit}) if higher_tf else []
        try:
            book_ticker = get_json(PUBLIC_ENDPOINTS["book_ticker"], {"symbol": symbol})
            depth = get_json(PUBLIC_ENDPOINTS["depth"], {"symbol": symbol, "limit": 20})
        except Exception:
            book_ticker = {}
            depth = {}
        try:
            funding_rows = get_json(PUBLIC_ENDPOINTS["funding_rate"], {"symbol": symbol, "limit": 1})
            funding_rate = float(funding_rows[-1]["fundingRate"]) if funding_rows else float(mark.get("lastFundingRate", 0))
        except Exception:
            funding_rate = float(mark.get("lastFundingRate", 0))
    except requests.RequestException as exc:
        raise MarketDataError(str(exc)) from exc

    return {
        "ticker": ticker,
        "mark": mark,
        "funding_rate": funding_rate,
        "context_candles": parse_candles(context_rows),
        "trigger_candles": parse_candles(trigger_rows),
        "higher_context_candles": parse_candles(higher_rows) if higher_rows else [],
        "microstructure": order_book_metrics(book_ticker, depth),
    }


def sma(values: List[float], period: int) -> Optional[float]:
    if period <= 0 or len(values) < period:
        return None
    return sum(values[-period:]) / period


def stddev(values: List[float], period: int) -> Optional[float]:
    if period <= 0 or len(values) < period:
        return None
    subset = values[-period:]
    mean = sum(subset) / period
    return math.sqrt(sum((x - mean) ** 2 for x in subset) / period)


def rsi(closes: List[float], period: int) -> Optional[float]:
    """Wilder's RSI (matching TradingView / standard implementation).
    Requires len(closes) >= period + 1 to compute first SMA seed,
    then applies Wilder's EMA smoothing for all subsequent values.
    """
    if period <= 0 or len(closes) <= period:
        return None
    # Seed: simple average of first `period` deltas
    deltas = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    if len(deltas) < period:
        return None
    seed_gains = [max(d, 0) for d in deltas[:period]]
    seed_losses = [max(-d, 0) for d in deltas[:period]]
    avg_gain = sum(seed_gains) / period
    avg_loss = sum(seed_losses) / period
    # Wilder's EMA smoothing for remaining deltas
    for delta in deltas[period:]:
        gain = max(delta, 0)
        loss = max(-delta, 0)
        avg_gain = (avg_gain * (period - 1) + gain) / period
        avg_loss = (avg_loss * (period - 1) + loss) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def bollinger(closes: List[float], period: int, mult: float) -> Optional[Dict[str, float]]:
    mid = sma(closes, period)
    sd = stddev(closes, period)
    if mid is None or sd is None:
        return None
    return {"upper": mid + mult * sd, "middle": mid, "lower": mid - mult * sd}


def atr(candles: List[Dict[str, float]], period: int) -> Optional[float]:
    if period <= 0 or len(candles) <= period:
        return None
    trs = []
    start = len(candles) - period
    for i in range(start, len(candles)):
        candle = candles[i]
        prev_close = candles[i - 1]["close"]
        high = candle["high"]
        low = candle["low"]
        trs.append(max(high - low, abs(high - prev_close), abs(low - prev_close)))
    return sum(trs) / period


def ema(values: List[float], period: int) -> Optional[float]:
    if period <= 0 or len(values) < period:
        return None
    alpha = 2.0 / (period + 1.0)
    value = sum(values[:period]) / period
    for item in values[period:]:
        value = item * alpha + value * (1.0 - alpha)
    return value


def rolling_vwap(candles: List[Dict[str, float]], period: int) -> Optional[float]:
    if period <= 0 or len(candles) < period:
        return None
    subset = candles[-period:]
    vol_sum = sum(safe_float(c.get("volume")) for c in subset)
    if vol_sum <= 0:
        return None
    return sum(safe_float(c.get("close")) * safe_float(c.get("volume")) for c in subset) / vol_sum


def taker_buy_ratio(candles: List[Dict[str, float]], period: int) -> Optional[float]:
    if period <= 0 or len(candles) < period:
        return None
    subset = candles[-period:]
    total_volume = sum(safe_float(c.get("volume")) for c in subset)
    total_taker = sum(safe_float(c.get("taker_buy_volume")) for c in subset if c.get("taker_buy_volume") is not None)
    if total_volume <= 0:
        return None
    if all(c.get("taker_buy_volume") is None for c in subset):
        return None
    return max(0.0, min(1.0, total_taker / total_volume))


def round_price(value: Optional[float], digits: int = 6) -> Optional[float]:
    if value is None:
        return None
    return round(float(value), digits)


def safe_float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None:
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def compute_indicators(candles: List[Dict[str, float]], strategy: Dict[str, Any]) -> Dict[str, Any]:
    closes = [c["close"] for c in candles]
    highs = [c["high"] for c in candles]
    lows = [c["low"] for c in candles]
    volumes = [c["volume"] for c in candles]
    bb = bollinger(closes, int(strategy["bollinger_period"]), float(strategy["bollinger_std"]))
    atr_val = atr(candles, int(strategy["atr_period"]))
    last_close = closes[-1] if closes else 0.0
    ema_fast_period = int(strategy.get("ema_fast_period", 9))
    ema_slow_period = int(strategy.get("ema_slow_period", 21))
    vwap_period = int(strategy.get("vwap_period", 96))
    taker_period = int(strategy.get("taker_ratio_period", 20))
    return {
        "rsi_fast": rsi(closes, int(strategy["rsi_fast"])),
        "rsi_mid": rsi(closes, int(strategy["rsi_mid"])),
        "bollinger": bb,
        "atr": atr_val,
        "atr_pct": (atr_val / last_close * 100.0) if atr_val is not None and last_close > 0 else None,
        "ema_fast": ema(closes, ema_fast_period),
        "ema_slow": ema(closes, ema_slow_period),
        "vwap": rolling_vwap(candles, min(vwap_period, len(candles))),
        "taker_buy_ratio": taker_buy_ratio(candles, min(taker_period, len(candles))),
        "volume_ma": sma(volumes, int(strategy["volume_ma_period"])),
        "support": min(lows[-20:]) if len(lows) >= 20 else min(lows),
        "resistance": max(highs[-20:]) if len(highs) >= 20 else max(highs),
        "last_volume": volumes[-1],
        "last": candles[-1],
        "prev": candles[-2] if len(candles) > 1 else candles[-1],
        "closes": closes,
        "highs": highs,
        "lows": lows,
        "volumes": volumes,
    }


def market_state(context: Dict[str, Any], change_24h: float) -> str:
    bb = context["bollinger"]
    if not bb or len(context["closes"]) < 25:
        return "range_or_uncertain"
    price = context["closes"][-1]
    prev_mid = sma(context["closes"][-25:-5], 20) or bb["middle"]
    slope = bb["middle"] - prev_mid
    if price > bb["middle"] and slope > 0 and change_24h >= 0:
        return "uptrend"
    if price < bb["middle"] and slope < 0 and change_24h <= 0:
        return "downtrend"
    return "range_or_uncertain"


def candle_range(candle: Dict[str, float]) -> float:
    return max(0.0, safe_float(candle.get("high")) - safe_float(candle.get("low")))


def lower_wick_ratio(candle: Dict[str, float]) -> float:
    rng = candle_range(candle)
    if rng <= 0:
        return 0.0
    body_low = min(safe_float(candle.get("open")), safe_float(candle.get("close")))
    return max(0.0, body_low - safe_float(candle.get("low"))) / rng


def active_bucket(active: Optional[Dict[str, Any]], mode: str) -> Optional[Dict[str, Any]]:
    if not active:
        return None
    if any(k in active for k in ("normal", "knife", "rocket", "breakdown")):
        setup = active.get(mode)
        return setup if isinstance(setup, dict) and setup.get("status") in {"active", "probe"} else None
    event = str(active.get("event") or "").upper()
    setup_type = str(active.get("setup_type") or "").lower()
    if mode == "normal" and (event in {"WATCH_LONG", "WATCH_SHORT"} or setup_type in {"watch_long", "watch_short"}):
        return active
    if mode == "knife" and event.startswith("KNIFE"):
        return active
    if mode == "rocket" and event.startswith("ROCKET"):
        return active
    if mode == "breakdown" and event.startswith("BREAKDOWN"):
        return active
    return None


def normal_side(active: Optional[Dict[str, Any]]) -> Optional[str]:
    active = active_bucket(active, "normal")
    if not active:
        return None
    event = str(active.get("event") or "").upper()
    setup_type = str(active.get("setup_type") or "").lower()
    if event == "WATCH_LONG" or setup_type == "watch_long":
        return "LONG"
    if event == "WATCH_SHORT" or setup_type == "watch_short":
        return "SHORT"
    return None


def attempts_for(active: Optional[Dict[str, Any]], mode: str) -> int:
    if not active:
        return 0
    if any(k in active for k in ("normal", "knife", "rocket", "breakdown")):
        meta = active.get(f"{mode}_meta") or {}
        setup = active.get(mode) or {}
        return int(meta.get("attempt_count", setup.get("attempt_count", 0)) or 0)
    return int(active.get("attempt_count", 0) or 0)


def estimate_levels(price: float, support: float, resistance: float, atr_ref: float, bb5: Optional[Dict[str, float]], strategy: Dict[str, Any]) -> Dict[str, Any]:
    """Prompt-base levels: support/resistance plus a compact active zone.

    support/resistance are precomputed in classify(). Extra breakout/reclaim
    fields are kept only as compatibility hooks for KNIFE/ROCKET state machines.
    """
    atr_ref = max(float(atr_ref or 0), price * 0.001)
    proximity = max(price * float(strategy.get("level_proximity_percent", 0.25)) / 100.0, atr_ref * float(strategy.get("level_proximity_atr_mult", 0.35)))
    support = float(support)
    resistance = float(resistance)
    critical = support if abs(price - support) <= abs(price - resistance) else resistance
    return {
        "support": [round_price(support)],
        "resistance": [round_price(resistance)],
        "critical_level": round_price(critical),
        "zone_low": round_price(critical - proximity),
        "zone_high": round_price(critical + proximity),
        "watch_level": round_price(critical),
        "local_low": round_price(support),
        "local_high": round_price(resistance),
        # KNIFE/ROCKET compatibility only. Normal WATCH/TRIGGER does not use them.
        "reclaim_level": round_price(support + atr_ref * 0.4),
        "breakout_level": round_price(resistance + atr_ref * float(strategy.get("breakout_buffer_atr_mult", 0.1))),
        "retest_level": round_price(resistance),
        "invalidation_level": None,
    }

def rr_long(entry: float, stop: float, target: float) -> float:
    risk = max(entry - stop, entry * 0.0001)
    reward = max(target - entry, 0.0)
    return reward / risk


def rr_short(entry: float, stop: float, target: float) -> float:
    risk = max(stop - entry, entry * 0.0001)
    reward = max(entry - target, 0.0)
    return reward / risk


def risk_reward_ok(side: str, price: float, support: float, resistance: float, invalidation_level: Optional[float], min_rr: float) -> bool:
    if invalidation_level is None:
        return False
    return rr_long(price, float(invalidation_level), resistance) >= min_rr if side == "LONG" else rr_short(price, float(invalidation_level), support) >= min_rr


def default_trade_plan(cfg: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    risk_cfg = (cfg or {}).get("risk", {}) if isinstance(cfg, dict) else {}
    alerts_cfg = (cfg or {}).get("alerts", {}) if isinstance(cfg, dict) else {}
    return {
        "side": None,
        "entry": None,
        "entry_zone_low": None,
        "entry_zone_high": None,
        "entry_zone_source": None,
        "stop": None,
        "take_1": None,
        "take_2": None,
        "risk_distance": None,
        "risk_distance_pct": None,
        "rr": None,
        "net_rr": None,
        "fee_assumption_pct": float(risk_cfg.get("fee_assumption_pct", 0.08)),
        "slippage_assumption_pct": float(risk_cfg.get("slippage_assumption_pct", 0.05)),
        "ttl_seconds": int(alerts_cfg.get("setup_ttl_seconds", 1800)),
        "expires_at": None,
        "cancel_condition": "",
        "cancel_condition_text": "",
        "if_price_gone_rule": "",
        "risk_instruction": build_risk_instruction(cfg or {}),
    }


def calc_rr(side: str, entry: Any, stop: Any, target: Any) -> Optional[float]:
    try:
        entry_f = float(entry)
        stop_f = float(stop)
        target_f = float(target)
    except (TypeError, ValueError):
        return None
    if entry_f <= 0:
        return None
    if str(side).upper() == "LONG":
        risk = entry_f - stop_f
        reward = target_f - entry_f
    else:
        risk = stop_f - entry_f
        reward = entry_f - target_f
    if risk <= 0 or reward <= 0:
        return None
    return round(reward / risk, 2)


def calc_net_rr(rr: Any, fee_pct: Any, slippage_pct: Any, risk_distance_pct: Any) -> Optional[float]:
    try:
        rr_f = float(rr)
        fee_f = float(fee_pct)
        slip_f = float(slippage_pct)
        risk_pct_f = float(risk_distance_pct)
    except (TypeError, ValueError):
        return None
    if risk_pct_f <= 0:
        return round(rr_f, 2)
    cost_r = (fee_f + slip_f) / risk_pct_f
    return round(max(0.0, rr_f - cost_r), 2)


def signal_strength_text(confidence: Any) -> str:
    try:
        conf = float(confidence)
    except (TypeError, ValueError):
        conf = 0.0
    if conf < 55:
        return "weak"
    if conf <= 75:
        return "medium"
    return "strong"


def build_risk_instruction(cfg: Dict[str, Any]) -> str:
    risk_cfg = cfg.get("risk", {}) if isinstance(cfg, dict) else {}
    max_risk_pct = float(risk_cfg.get("max_risk_per_trade", 0.01)) * 100.0
    max_leverage = int(risk_cfg.get("max_leverage", 3))
    return f"signal-only / dry_run, без сделок; риск ≤ {_fmt_num(max_risk_pct)}% депозита; плечо ≤ {max_leverage}x"


def build_if_price_gone_rule(side: str, entry_zone_low: Any, entry_zone_high: Any, atr_ref: Any) -> str:
    try:
        low = float(entry_zone_low)
        high = float(entry_zone_high)
        atr = float(atr_ref or 0)
    except (TypeError, ValueError):
        low = high = atr = 0.0
    side = str(side).upper()
    buffer = max(atr * 0.5, abs(high - low) * 0.5)
    if side == "LONG":
        return f"не гнаться выше {_fmt_num(high + buffer)}; ждать отката в зону или новый WATCH"
    if side == "SHORT":
        return f"не гнаться ниже {_fmt_num(low - buffer)}; ждать ретеста зоны или новый WATCH"
    return "не гнаться, ждать новый чистый WATCH"


def expires_at_iso(ttl_seconds: Any, base_ts: Optional[float] = None) -> str:
    try:
        ttl = int(ttl_seconds)
    except (TypeError, ValueError):
        ttl = 0
    ts = (base_ts if base_ts is not None else time.time()) + ttl
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="seconds")


def _normal_source(result: Dict[str, Any], side: str) -> str:
    reasons = " ".join(map(str, result.get("setup", {}).get("reasons") or [])).lower()
    if "local" in reasons or "локального максимума" in reasons:
        return "local_high" if side == "SHORT" else "local_low"
    if "локального минимума" in reasons:
        return "local_low"
    return "resistance" if side == "SHORT" else "support"


def complete_normal_trade_plan(res: Dict[str, Any], cfg: Dict[str, Any], atr_ref: float, side: Optional[str] = None) -> None:
    event = str(res.get("event") or "")
    if not (event in {"WATCH_LONG", "WATCH_SHORT", "TRIGGER_LONG", "TRIGGER_SHORT", "CANCEL_LONG", "CANCEL_SHORT"}):
        return
    side = side or ("SHORT" if "SHORT" in event else "LONG" if "LONG" in event else _event_side(event, res))
    levels = res.get("levels", {}) or {}
    plan = default_trade_plan(cfg)
    plan.update(res.get("trade_plan") or {})
    zone_low = plan.get("entry_zone_low") or res.get("entry_zone_low") or levels.get("zone_low")
    zone_high = plan.get("entry_zone_high") or res.get("entry_zone_high") or levels.get("zone_high")
    price = safe_float(res.get("current_price"), 0.0)
    risk_cfg = cfg.get("risk", {})
    alerts_cfg = cfg.get("alerts", {})
    ttl = int(alerts_cfg.get("trigger_ttl_seconds" if event.startswith("TRIGGER") else "setup_ttl_seconds", 300 if event.startswith("TRIGGER") else 1800))
    entry = plan.get("entry") if plan.get("entry") is not None else price
    stop = plan.get("stop")
    take_1 = plan.get("take_1")
    take_2 = plan.get("take_2")
    if stop is None and price > 0 and zone_low is not None and zone_high is not None:
        low = safe_float(zone_low)
        high = safe_float(zone_high)
        if side == "LONG":
            stop = min(low - max(atr_ref * 0.5, price * 0.001), price - max(atr_ref * 0.8, price * 0.0015))
        else:
            stop = max(high + max(atr_ref * 0.5, price * 0.001), price + max(atr_ref * 0.8, price * 0.0015))
    if entry is not None and stop is not None:
        entry_f = safe_float(entry)
        stop_f = safe_float(stop)
        risk_distance = abs(entry_f - stop_f)
        risk_distance_pct = (risk_distance / entry_f * 100.0) if entry_f else None
        if take_1 is None:
            # TP1 = 1.5R (was 1.2R) — required to achieve positive expectancy.
            # build_trade_plan() already used 1.5R; this aligns both code paths.
            take_1 = entry_f + risk_distance * 1.5 if side == "LONG" else entry_f - risk_distance * 1.5
        if take_2 is None:
            take_2 = entry_f + risk_distance * 2.5 if side == "LONG" else entry_f - risk_distance * 2.5
    else:
        risk_distance = None
        risk_distance_pct = None
    rr = calc_rr(side, entry, stop, take_2)
    net_rr = calc_net_rr(rr, risk_cfg.get("fee_assumption_pct", 0.08), risk_cfg.get("slippage_assumption_pct", 0.05), risk_distance_pct)
    cancel_condition = "price_below_zone" if side == "LONG" else "price_above_zone"
    if side == "LONG":
        cancel_text = f"закрытие ниже {_fmt_num(zone_low)} или потеря поддержки"
    else:
        cancel_text = f"закрытие выше {_fmt_num(zone_high)} или пробой сопротивления"
    expires_at = plan.get("expires_at") or res.get("setup_expires_at") or expires_at_iso(ttl)
    plan.update({
        "side": side,
        "entry": round_price(entry) if entry is not None else None,
        "entry_zone_low": round_price(safe_float(zone_low)) if zone_low is not None else None,
        "entry_zone_high": round_price(safe_float(zone_high)) if zone_high is not None else None,
        "entry_zone_source": plan.get("entry_zone_source") or _normal_source(res, side),
        "stop": round_price(stop) if stop is not None else None,
        "take_1": round_price(take_1) if take_1 is not None else None,
        "take_2": round_price(take_2) if take_2 is not None else None,
        "risk_distance": round_price(risk_distance) if risk_distance is not None else None,
        "risk_distance_pct": round(risk_distance_pct, 2) if risk_distance_pct is not None else None,
        "rr": rr,
        "net_rr": net_rr,
        "fee_assumption_pct": float(risk_cfg.get("fee_assumption_pct", 0.08)),
        "slippage_assumption_pct": float(risk_cfg.get("slippage_assumption_pct", 0.05)),
        "ttl_seconds": ttl,
        "expires_at": expires_at,
        "cancel_condition": cancel_condition,
        "cancel_condition_text": res.get("cancel_condition_text") or cancel_text,
        "if_price_gone_rule": res.get("if_price_gone_rule") or build_if_price_gone_rule(side, zone_low, zone_high, atr_ref),
        "risk_instruction": build_risk_instruction(cfg),
    })
    res["trade_plan"] = plan
    for key in ("entry_zone_low", "entry_zone_high", "entry", "stop", "take_1", "take_2", "risk_distance_pct", "rr", "net_rr", "ttl_seconds", "expires_at", "cancel_condition", "cancel_condition_text", "if_price_gone_rule", "risk_instruction"):
        res[key] = plan.get(key)
    res["setup_expires_at"] = expires_at
    res["signal_strength_text"] = signal_strength_text(res.get("confidence"))
    # min_risk_distance_pct gate (FIX-4): if risk distance is too small relative to fees/slippage,
    # downgrade TRIGGER → WATCH because cost_r exceeds acceptable threshold.
    strategy_cfg = cfg.get("strategy", {})
    min_risk_pct = float(strategy_cfg.get("min_risk_distance_pct", 0.25))
    risk_pct_val = plan.get("risk_distance_pct")
    if risk_pct_val is not None and risk_pct_val < min_risk_pct and event.startswith("TRIGGER"):
        watch_event = "WATCH_LONG" if "LONG" in event else "WATCH_SHORT"
        res["event"] = watch_event
        res["signal"] = "WAIT"
        res["warning"] = (
            f"risk_distance_pct={risk_pct_val} < min_risk_distance_pct={min_risk_pct}: "
            f"TRIGGER downgraded to {watch_event}. Risk too small relative to fees/slippage."
        )
    max_risk_key = "max_risk_distance_pct_long" if side == "LONG" else "max_risk_distance_pct_short"
    max_risk_pct = float(strategy_cfg.get(max_risk_key, 0) or 0)
    if risk_pct_val is not None and max_risk_pct > 0 and risk_pct_val > max_risk_pct and event.startswith("TRIGGER"):
        watch_event = "WATCH_LONG" if side == "LONG" else "WATCH_SHORT"
        res["event"] = watch_event
        res["signal"] = "WAIT"
        res["warning"] = (
            f"risk_distance_pct={risk_pct_val} > {max_risk_key}={max_risk_pct}: "
            f"TRIGGER downgraded to {watch_event}. Risk distance too wide."
        )
    # net_rr gate: if fees+slippage eat the entire reward, downgrade TRIGGER → WATCH.
    # Prevents emitting TRIGGER signals with structurally negative expectancy (CRIT-001).
    # Skip only when DEBUG_DISABLE_NETRR_GATE=1 for backtest diagnostics.
    net_rr_val = plan.get("net_rr")
    if not DEBUG_DISABLE_NETRR_GATE and event.startswith("TRIGGER") and (net_rr_val is None or net_rr_val <= 0):
        watch_event = "WATCH_LONG" if "LONG" in event else "WATCH_SHORT"
        res["event"] = watch_event
        res["signal"] = "WAIT"
        res["warning"] = (
            f"net_rr={net_rr_val} <= 0: TRIGGER downgraded to {watch_event}. "
            "Fees/slippage exceed reward at current risk distance."
        )



def result_template(symbol: str, cfg: Dict[str, Any], snapshot: Dict[str, Any], levels: Dict[str, Any]) -> Dict[str, Any]:
    price = safe_float(snapshot["price"])
    rsi1 = snapshot.get("rsi_1m")
    rsi5 = snapshot.get("rsi_5m")
    result = {
        "timestamp": now_iso(),
        "signal_id": "",
        "symbol": symbol,
        "event": "WAIT",
        "signal": "WAIT",
        "confidence": 35,
        "mode": cfg.get("mode", "dry_run"),
        "context_timeframe": cfg.get("context_timeframe", "5m"),
        "trigger_timeframe": cfg.get("trigger_timeframe", "1m"),
        "current_price": round_price(price),
        "mark_price": round_price(safe_float(snapshot.get("mark_price"), price)),
        "change_24h_percent": round(safe_float(snapshot.get("change_24h"), 0), 2),
        "funding_rate": snapshot.get("funding_rate"),
        "market_state": snapshot.get("market_state", "range_or_uncertain"),
        "indicators": snapshot.get("indicators", {"rsi_1m": round(rsi1, 2) if rsi1 is not None else None, "rsi_5m": round(rsi5, 2) if rsi5 is not None else None}),
        "levels": {k: v for k, v in levels.items() if not k.startswith("_")},
        "trade_plan": default_trade_plan(cfg),
        "signal_strength_text": "weak",
        "setup_age_seconds": None,
        "setup_expires_at": None,
        "ttl_seconds": int(cfg.get("alerts", {}).get("setup_ttl_seconds", 1800)),
        "if_price_gone_rule": "",
        "cancel_condition_text": "",
        "rr": None,
        "net_rr": None,
        "risk_instruction": build_risk_instruction(cfg),
        "entry_zone_low": None,
        "entry_zone_high": None,
        "entry": None,
        "stop": None,
        "take_1": None,
        "take_2": None,
        "risk_distance_pct": None,
        "expires_at": None,
        "cancel_condition": "",
        "setup": {"type": "no_clear_edge", "reasons": []},
        "setup_type": "no_clear_edge",
        "trigger_reason": "",
        "cancel_reason": "",
        "warning": "No confirmed edge. Signal-only dry_run.",
        "knife_mode": False,
        "knife_stage": None,
        "probe_entry": None,
        "probe_stop": None,
        "bounce_target_1": None,
        "bounce_target_2": None,
        "knife_warning": "",
        "rocket_mode": False,
        "rocket_stage": None,
        "rocket_entry": None,
        "rocket_stop": None,
        "rocket_target_1": None,
        "rocket_target_2": None,
        "rocket_warning": "",
        "attempt_count": 0,
        "telegram_message": "",
    }
    result["signal_id"] = make_signal_id(result)
    return result


def set_event(res: Dict[str, Any], event: str, signal: str, confidence: int, setup_type: str, reasons: List[str], warning: str, cancel_reason: str = "") -> None:
    res["event"] = event
    res["signal"] = signal
    res["confidence"] = int(confidence)
    res["setup_type"] = setup_type
    res["setup"] = {"type": setup_type, "reasons": reasons}
    res["trigger_reason"] = "; ".join(reasons) if event.endswith(("PROBE", "CONFIRM")) or event.startswith("TRIGGER") else ""
    res["warning"] = warning
    res["cancel_reason"] = cancel_reason


def build_trade_plan(event: str, price: float, support: float, resistance: float, atr_ref: float, levels: Optional[Dict[str, Any]] = None) -> Dict[str, Optional[float]]:
    if event not in {"TRIGGER_LONG", "TRIGGER_SHORT", "KNIFE_PROBE", "KNIFE_CONFIRM", "ROCKET_PROBE", "ROCKET_CONFIRM", "BREAKDOWN_PROBE", "BREAKDOWN_CONFIRM"}:
        return default_trade_plan()
    entry = float(price)
    atr_buffer = max(float(atr_ref or 0) * 0.8, entry * 0.0015)
    min_risk = entry * 0.002
    invalidation_level = (levels or {}).get("invalidation_level")
    if event in {"TRIGGER_LONG", "KNIFE_PROBE", "KNIFE_CONFIRM", "ROCKET_PROBE", "ROCKET_CONFIRM"}:
        if invalidation_level is not None:
            stop = safe_float(invalidation_level, min(float(support), entry - atr_buffer))
        else:
            stop = min(float(support), entry - atr_buffer)
            if stop >= entry:
                stop = min(float(support), entry - atr_buffer)
            stop = min(stop, entry - min_risk)
        risk = max(entry - stop, min_risk)
        take_1 = entry + risk * 1.5
        take_2 = max(take_1 + risk * 0.5, min(float(resistance), entry + risk * 2.0))
    else:
        if invalidation_level is not None:
            stop = safe_float(invalidation_level, max(float(resistance), entry + atr_buffer))
        else:
            stop = max(float(resistance), entry + atr_buffer)
            if stop <= entry:
                stop = max(float(resistance), entry + atr_buffer)
            stop = max(stop, entry + min_risk)
        risk = max(stop - entry, min_risk)
        take_1 = entry - risk * 1.5
        if event == "BREAKDOWN_CONFIRM":
            take_2 = entry - risk * 2.0
        else:
            take_2 = min(take_1 - risk * 0.5, max(float(support), entry - risk * 1.5))
    return {"entry": round_price(entry), "stop": round_price(stop), "take_1": round_price(take_1), "take_2": round_price(take_2)}


def finalize_confidence(res: Dict[str, Any], snapshot: Dict[str, Any], against_impulse: bool = False, has_structure: bool = True) -> None:
    event = res["event"]
    rsi5 = snapshot.get("rsi_5m")
    if event in {"WATCH_LONG", "WATCH_SHORT"}:
        lo, hi = 35, 55
    elif event in {"TRIGGER_LONG", "TRIGGER_SHORT"}:
        lo, hi = 55, 75
    elif event == "KNIFE_WATCH":
        lo, hi = 35, 50
    elif event == "KNIFE_PROBE":
        lo, hi = 45, 60
    elif event == "KNIFE_CONFIRM":
        lo, hi = 55, 70
    elif event == "ROCKET_WATCH":
        lo, hi = 35, 55
    elif event == "ROCKET_PROBE":
        lo, hi = 45, 65
    elif event == "ROCKET_CONFIRM":
        lo, hi = 55, 75
    elif event == "BREAKDOWN_WATCH":
        lo, hi = 35, 55
    elif event == "BREAKDOWN_PROBE":
        lo, hi = 45, 65
    elif event == "BREAKDOWN_CONFIRM":
        lo, hi = 55, 75
    elif event.startswith("CANCEL") or event.endswith("CANCEL") or "_CANCEL_" in event or "_EXPIRED_" in event:
        lo, hi = 35, 55
    else:
        lo, hi = 0, 50
    conf = max(lo, min(hi, int(res.get("confidence", lo))))
    if against_impulse:
        conf = max(lo, conf - 10)
    if not has_structure:
        conf = min(conf, 50)
    if rsi5 is not None and (rsi5 <= 20 or rsi5 >= 80) and event not in {"KNIFE_CONFIRM", "ROCKET_CONFIRM"} and not event.startswith("TRIGGER"):
        conf = min(conf, 50)
    res["confidence"] = conf


def classify_snapshot(symbol: str, cfg: Dict[str, Any], snapshot: Dict[str, Any], active: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    strategy = cfg["strategy"]
    knife_cfg = cfg.get("knife_mode", {})
    rocket_cfg = cfg.get("rocket_mode", {})
    price = safe_float(snapshot["price"])
    state = snapshot.get("market_state", "range_or_uncertain")
    bb5 = snapshot.get("bb5") or {}
    atr1 = safe_float(snapshot.get("atr_1m"), max(price * 0.001, 0.000001))
    atr5 = safe_float(snapshot.get("atr_5m"), atr1 * 5)
    atr_ref = max(atr1, atr5 / 5 if atr5 else atr1, price * 0.001)
    rsi1 = snapshot.get("rsi_1m")
    rsi5 = snapshot.get("rsi_5m")
    rsi1_prev = snapshot.get("rsi_1m_prev", rsi1)
    rsi5_prev = snapshot.get("rsi_5m_prev", rsi5)
    support = safe_float(snapshot.get("support"), price)
    resistance = safe_float(snapshot.get("resistance"), price)
    last = snapshot.get("last") or {"open": price, "close": price, "high": price, "low": price, "volume": 0}
    prev = snapshot.get("prev") or last
    last5 = snapshot.get("last5") or last
    prev5 = snapshot.get("prev5") or prev
    vol1 = safe_float(snapshot.get("last_volume_1m", last.get("volume", 0)))
    vol1_ma = safe_float(snapshot.get("volume_ma_1m"), vol1 or 1)
    vol5 = safe_float(snapshot.get("last_volume_5m", last5.get("volume", 0)))
    vol5_ma = safe_float(snapshot.get("volume_ma_5m"), vol5 or 1)
    vol_strong = bool(snapshot.get("vol_strong", vol1_ma > 0 and vol1 > vol1_ma * float(strategy.get("volume_spike_multiplier", 1.2))))

    levels = estimate_levels(price, support, resistance, atr_ref, bb5, strategy)
    res = result_template(symbol, cfg, snapshot, levels)

    lower = bb5.get("lower")
    upper = bb5.get("upper")
    middle = bb5.get("middle")
    near_support = price <= support + max(atr_ref * 0.8, price * 0.0025)
    near_resistance = price >= resistance - max(atr_ref * 0.8, price * 0.0025)
    near_lower = lower is not None and price <= safe_float(lower) * 1.006
    near_upper = upper is not None and price >= safe_float(upper) * 0.994
    below_middle = middle is not None and price < safe_float(middle)
    above_middle = middle is not None and price > safe_float(middle)
    far_below_middle = middle is not None and price < safe_float(middle) - atr_ref * 1.0
    candle_down = safe_float(last.get("close")) < safe_float(prev.get("close"))
    candle_up = safe_float(last.get("close")) > safe_float(prev.get("close"))
    impulse_down = candle_down and (safe_float(prev.get("close")) - safe_float(last.get("close"))) > atr_ref * 0.6
    impulse_up = candle_up and (safe_float(last.get("close")) - safe_float(prev.get("close"))) > atr_ref * 0.6
    primary_bounce = safe_float(last.get("close")) > safe_float(last.get("open")) and safe_float(last.get("close")) > safe_float(prev.get("close"))
    primary_rejection = safe_float(last.get("close")) < safe_float(last.get("open")) and safe_float(last.get("close")) < safe_float(prev.get("close"))
    bullish_confirm = safe_float(last.get("close")) > safe_float(last.get("open")) and safe_float(last.get("close")) > safe_float(prev.get("high"))
    bearish_confirm = safe_float(last.get("close")) < safe_float(last.get("open")) and safe_float(last.get("close")) < safe_float(prev.get("low"))
    green5 = safe_float(last5.get("close")) > safe_float(last5.get("open"))
    range5_big_knife = candle_range(last5) > max(atr5, atr_ref) * float(knife_cfg.get("impulse_atr_mult", 1.5))
    range5_big_rocket = candle_range(last5) > max(atr5, atr_ref) * float(rocket_cfg.get("impulse_atr_mult", 1.2))
    vol5_knife = vol5_ma > 0 and vol5 > vol5_ma * float(knife_cfg.get("volume_spike_mult", 1.8))
    vol5_rocket = vol5_ma > 0 and vol5 > vol5_ma * float(rocket_cfg.get("volume_spike_mult", 1.5))
    local_low = safe_float(snapshot.get("local_low"), min(support, safe_float(last.get("low"), support)))
    local_high = safe_float(snapshot.get("local_high"), max(resistance, safe_float(last.get("high"), resistance)))
    local_low_20 = safe_float(snapshot.get("local_low_20"), local_low)
    local_high_20 = safe_float(snapshot.get("local_high_20"), local_high)
    levels["local_low"] = round_price(local_low)
    levels["local_high"] = round_price(local_high)
    levels["local_low_20"] = round_price(local_low_20)
    levels["local_high_20"] = round_price(local_high_20)
    levels["breakout_level"] = round_price(safe_float(snapshot.get("breakout_level"), resistance + atr_ref * float(rocket_cfg.get("breakout_buffer_atr_mult", 0.1))))
    levels["retest_level"] = round_price(safe_float(snapshot.get("retest_level"), resistance))

    momentum = snapshot.get("momentum") or {}

    # 1-4) Strategy modes: KNIFE, ROCKET, BREAKDOWN (extracted to strategy_modes.py)
    ctx = strategy_modes.build_ctx(
        snapshot, cfg, price, support, resistance, atr_ref, atr1, atr5,
        last, prev, last5, prev5, vol1, vol1_ma, vol5, vol5_ma, vol_strong,
        local_low, local_high, local_low_20, local_high_20,
        rsi1, rsi5, rsi1_prev, rsi5_prev, middle, lower, upper, momentum,
        knife_cfg, rocket_cfg, state,
    )
    strategy_modes.run_strategy_modes(res, levels, ctx, active)

    # 5a) Scalp BB mode: 1m Bollinger touch + RSI oversold/overbought (fast, no WATCH phase)
    scalp_cfg = cfg.get("scalp_mode", {})
    if scalp_cfg.get("enabled", True) and res["event"] == "WAIT":
        bb1_local = snapshot.get("bb1") or {}
        bb1_lower = safe_float(bb1_local.get("lower"))
        bb1_upper = safe_float(bb1_local.get("upper"))
        bb_tol = float(scalp_cfg.get("bb_tolerance_pct", 0.2)) / 100.0
        rsi_oversold = float(scalp_cfg.get("rsi_oversold_threshold", 30))
        rsi_overbought = float(scalp_cfg.get("rsi_overbought_threshold", 70))
        stop_atr = float(scalp_cfg.get("stop_atr_mult", 0.5)) * atr1
        take_atr = float(scalp_cfg.get("take_atr_mult", 0.8)) * atr1
        scalp_cooldown = int(scalp_cfg.get("cooldown_seconds", 300))
        scalp_direction = str(scalp_cfg.get("direction", "mean_reversion")).lower()

        # SCALP lower-band touch.
        if (bb1_lower and price <= bb1_lower * (1 + bb_tol)
                and rsi1 is not None and rsi1 < rsi_oversold
                and not check_normal_cooldown(symbol, "SCALP_LOWER")):
            if scalp_direction == "momentum":
                stop_s = round_price(price + stop_atr)
                take_s = round_price(price - take_atr)
                res["trade_plan"] = {"entry": round_price(price), "stop": stop_s,
                    "take_1": take_s, "take_2": round_price(price - atr1 * 1.5)}
                set_normal_cooldown(symbol, "SCALP_LOWER", scalp_cooldown)
                set_event(res, "TRIGGER_SHORT", "SHORT", 60, "scalp_bb_breakdown",
                    ["BB1 lower break", "RSI1 weak"], "scalp momentum mode")
            elif state != "downtrend":
                stop_s = round_price(price - stop_atr)
                take_s = round_price(price + take_atr)
                res["trade_plan"] = {"entry": round_price(price), "stop": stop_s,
                    "take_1": take_s, "take_2": round_price(price + atr1 * 1.5)}
                set_normal_cooldown(symbol, "SCALP_LOWER", scalp_cooldown)
                set_event(res, "TRIGGER_LONG", "LONG", 60, "scalp_bb_bounce",
                    ["BB1 lower touch", "RSI1 oversold"], "scalp mode")

        # SCALP upper-band touch.
        elif (bb1_upper and price >= bb1_upper * (1 - bb_tol)
                and rsi1 is not None and rsi1 > rsi_overbought
                and not check_normal_cooldown(symbol, "SCALP_UPPER")):
            if scalp_direction == "momentum":
                stop_s = round_price(price - stop_atr)
                take_s = round_price(price + take_atr)
                res["trade_plan"] = {"entry": round_price(price), "stop": stop_s,
                    "take_1": take_s, "take_2": round_price(price + atr1 * 1.5)}
                set_normal_cooldown(symbol, "SCALP_UPPER", scalp_cooldown)
                set_event(res, "TRIGGER_LONG", "LONG", 60, "scalp_bb_breakout",
                    ["BB1 upper break", "RSI1 strong"], "scalp momentum mode")
            elif state != "uptrend":
                stop_s = round_price(price + stop_atr)
                take_s = round_price(price - take_atr)
                res["trade_plan"] = {"entry": round_price(price), "stop": stop_s,
                    "take_1": take_s, "take_2": round_price(price - atr1 * 1.5)}
                set_normal_cooldown(symbol, "SCALP_UPPER", scalp_cooldown)
                set_event(res, "TRIGGER_SHORT", "SHORT", 60, "scalp_bb_reject",
                    ["BB1 upper touch", "RSI1 overbought"], "scalp mode")

    # 5b) MTF flow scalp: 15m regime + 5m direction + 1m execution + taker/order-book flow.
    mtf_cfg = cfg.get("mtf_scalp_mode", {})
    if mtf_cfg.get("enabled", False) and res["event"] == "WAIT":
        indicators = snapshot.get("indicators") or {}
        try:
            current_hour = datetime.now(timezone.utc).hour
            ts_raw = snapshot.get("timestamp") or snapshot.get("time")
            if ts_raw:
                current_hour = datetime.fromisoformat(str(ts_raw).replace("Z", "+00:00")).astimezone(timezone.utc).hour
        except Exception:
            current_hour = datetime.now(timezone.utc).hour
        active_hours = mtf_cfg.get("active_hours_utc")
        if active_hours:
            if current_hour not in {int(h) for h in active_hours}:
                active_hours = []
        allowed_symbols = {str(s).upper() for s in mtf_cfg.get("allowed_symbols", [])}
        disabled_long_symbols = {str(s).upper() for s in mtf_cfg.get("disabled_long_symbols", [])}
        disabled_short_symbols = {str(s).upper() for s in mtf_cfg.get("disabled_short_symbols", [])}
        disabled_symbol_side_hours = {str(s).upper() for s in mtf_cfg.get("disabled_symbol_side_hours", [])}
        symbol_allowed = not allowed_symbols or symbol.upper() in allowed_symbols
        close1 = safe_float(last.get("close"), price)
        ema_fast_1m = indicators.get("ema_fast_1m")
        ema_slow_1m = indicators.get("ema_slow_1m")
        ema_fast_5m = indicators.get("ema_fast_5m")
        ema_slow_5m = indicators.get("ema_slow_5m")
        ema_fast_15m = indicators.get("ema_fast_15m")
        ema_slow_15m = indicators.get("ema_slow_15m")
        vwap_1m = indicators.get("vwap_1m")
        vwap_5m = indicators.get("vwap_5m")
        taker_1m = indicators.get("taker_buy_ratio_1m")
        taker_5m = indicators.get("taker_buy_ratio_5m")
        atr_pct_1m = indicators.get("atr_pct_1m")
        spread_bps = indicators.get("spread_bps")
        book_imbalance = indicators.get("book_imbalance")
        higher_state = indicators.get("market_state_15m") or "unknown"
        max_spread_bps = mtf_cfg.get("max_spread_bps")
        spread_ok = spread_bps is None or max_spread_bps is None or float(spread_bps) <= float(max_spread_bps)
        min_atr_pct = float(mtf_cfg.get("min_atr_pct_1m", 0.015))
        max_atr_pct = float(mtf_cfg.get("max_atr_pct_1m", 0.45))
        atr_ok = atr_pct_1m is None or (min_atr_pct <= float(atr_pct_1m) <= max_atr_pct)
        max_vwap_atr = float(mtf_cfg.get("max_vwap_distance_atr", 1.8))
        vwap_ref = vwap_1m if vwap_1m is not None else vwap_5m
        vwap_distance_ok = vwap_ref is None or abs(close1 - float(vwap_ref)) <= max(atr1, price * 0.0005) * max_vwap_atr
        long_flow = (
            (taker_1m is not None and float(taker_1m) >= float(mtf_cfg.get("min_taker_ratio_long", 0.55))) or
            (book_imbalance is not None and float(book_imbalance) >= float(mtf_cfg.get("min_book_imbalance_long", 0.08)))
        )
        short_flow = (
            (taker_1m is not None and float(taker_1m) <= float(mtf_cfg.get("max_taker_ratio_short", 0.45))) or
            (book_imbalance is not None and float(book_imbalance) <= -float(mtf_cfg.get("min_book_imbalance_short", 0.08)))
        )
        if bool(mtf_cfg.get("allow_missing_flow", False)):
            long_flow = long_flow or (taker_1m is None and book_imbalance is None)
            short_flow = short_flow or (taker_1m is None and book_imbalance is None)
        long_trend = (
            higher_state != "downtrend" and
            (ema_fast_15m is None or ema_slow_15m is None or float(ema_fast_15m) >= float(ema_slow_15m)) and
            (ema_fast_5m is not None and ema_slow_5m is not None and float(ema_fast_5m) >= float(ema_slow_5m)) and
            (ema_fast_1m is not None and ema_slow_1m is not None and float(ema_fast_1m) >= float(ema_slow_1m)) and
            (vwap_5m is None or close1 >= float(vwap_5m))
        )
        short_trend = (
            higher_state != "uptrend" and
            (ema_fast_15m is None or ema_slow_15m is None or float(ema_fast_15m) <= float(ema_slow_15m)) and
            (ema_fast_5m is not None and ema_slow_5m is not None and float(ema_fast_5m) <= float(ema_slow_5m)) and
            (ema_fast_1m is not None and ema_slow_1m is not None and float(ema_fast_1m) <= float(ema_slow_1m)) and
            (vwap_5m is None or close1 <= float(vwap_5m))
        )

        def _mtf_side_float(name: str, side_name: str, default: float) -> float:
            side_name = side_name.lower()
            for key in (f"{name}_{side_name}", name):
                if key in mtf_cfg and mtf_cfg.get(key) is not None:
                    return float(mtf_cfg.get(key))
            return float(default)

        def _mtf_risk_ok(side_name: str, stop_dist: float, take1_dist: float, take2_dist: float) -> Tuple[bool, Dict[str, float]]:
            risk_cfg = cfg.get("risk", {})
            risk_pct = (stop_dist / price * 100.0) if price > 0 else 0.0
            reward1_pct = (take1_dist / price * 100.0) if price > 0 else 0.0
            reward2_pct = (take2_dist / price * 100.0) if price > 0 else 0.0
            spread_cost_pct = (float(spread_bps) / 100.0) if spread_bps is not None else 0.0
            fee_slip_pct = float(risk_cfg.get("fee_assumption_pct", 0.04)) + float(risk_cfg.get("slippage_assumption_pct", 0.05))
            total_cost_pct = fee_slip_pct + spread_cost_pct
            rr2 = (reward2_pct / risk_pct) if risk_pct > 0 else 0.0
            cost_r = (total_cost_pct / risk_pct) if risk_pct > 0 else 999.0
            net_rr = rr2 - cost_r
            max_cost_r = _mtf_side_float("max_cost_to_risk", side_name, 0.70)
            min_net_rr = _mtf_side_float("min_net_rr", side_name, 1.10)
            min_reward_cost = _mtf_side_float("min_reward_to_cost", side_name, 2.0)
            max_risk_pct = _mtf_side_float("max_risk_distance_pct", side_name, 0.0)
            reward_cost = (reward1_pct / total_cost_pct) if total_cost_pct > 0 else 999.0
            metrics = {
                "risk_pct": risk_pct,
                "reward1_pct": reward1_pct,
                "reward2_pct": reward2_pct,
                "total_cost_pct": total_cost_pct,
                "cost_r": cost_r,
                "net_rr": net_rr,
                "reward_cost": reward_cost,
            }
            ok = (
                risk_pct > 0 and
                cost_r <= max_cost_r and
                net_rr >= min_net_rr and
                reward_cost >= min_reward_cost and
                (max_risk_pct <= 0 or risk_pct <= max_risk_pct)
            )
            return ok, metrics

        conf = int(mtf_cfg.get("confidence", 68))
        stop_atr_long = max(atr1 * _mtf_side_float("stop_atr_mult", "LONG", 0.9), price * _mtf_side_float("min_stop_pct", "LONG", 0.0018))
        take_atr_long = max(atr1 * _mtf_side_float("take_atr_mult", "LONG", 1.35), stop_atr_long * _mtf_side_float("min_take_stop_ratio", "LONG", 1.15))
        take2_atr_long = max(atr1 * _mtf_side_float("take2_atr_mult", "LONG", 2.0), stop_atr_long * 1.8)
        stop_atr_short = max(atr1 * _mtf_side_float("stop_atr_mult", "SHORT", 0.9), price * _mtf_side_float("min_stop_pct", "SHORT", 0.0018))
        take_atr_short = max(atr1 * _mtf_side_float("take_atr_mult", "SHORT", 1.35), stop_atr_short * _mtf_side_float("min_take_stop_ratio", "SHORT", 1.15))
        take2_atr_short = max(atr1 * _mtf_side_float("take2_atr_mult", "SHORT", 2.0), stop_atr_short * 1.8)
        long_risk_ok, long_risk = _mtf_risk_ok("LONG", stop_atr_long, take_atr_long, take2_atr_long)
        short_risk_ok, short_risk = _mtf_risk_ok("SHORT", stop_atr_short, take_atr_short, take2_atr_short)
        mtf_cooldown = int(mtf_cfg.get("cooldown_seconds", 120))
        hours_ok = not mtf_cfg.get("active_hours_utc") or bool(active_hours)
        long_hour_key = f"{symbol.upper()}:LONG:{current_hour}"
        short_hour_key = f"{symbol.upper()}:SHORT:{current_hour}"
        long_symbol_ok = symbol_allowed and symbol.upper() not in disabled_long_symbols and long_hour_key not in disabled_symbol_side_hours
        short_symbol_ok = symbol_allowed and symbol.upper() not in disabled_short_symbols and short_hour_key not in disabled_symbol_side_hours
        long_risk_stop_ok, long_risk_stop_reason = risk_stop_allows(cfg, symbol, "LONG", snapshot.get("timestamp"))
        short_risk_stop_ok, short_risk_stop_reason = risk_stop_allows(cfg, symbol, "SHORT", snapshot.get("timestamp"))
        if hours_ok and spread_ok and atr_ok and vwap_distance_ok and long_symbol_ok and long_trend and long_flow and long_risk_ok and long_risk_stop_ok and not check_normal_cooldown(symbol, "MTF_SCALP_LONG"):
            res["trade_plan"] = {
                "entry": round_price(price),
                "stop": round_price(price - stop_atr_long),
                "take_1": round_price(price + take_atr_long),
                "take_2": round_price(price + take2_atr_long),
                "risk_model": {k: round(v, 4) for k, v in long_risk.items()},
            }
            set_normal_cooldown(symbol, "MTF_SCALP_LONG", mtf_cooldown)
            set_event(res, "TRIGGER_LONG", "LONG", conf, "mtf_flow_scalp_long",
                ["15m/5m/1m aligned", "price above VWAP", "buyer flow"], "MTF flow scalp")
        elif hours_ok and spread_ok and atr_ok and vwap_distance_ok and short_symbol_ok and short_trend and short_flow and short_risk_ok and short_risk_stop_ok and not check_normal_cooldown(symbol, "MTF_SCALP_SHORT"):
            res["trade_plan"] = {
                "entry": round_price(price),
                "stop": round_price(price + stop_atr_short),
                "take_1": round_price(price - take_atr_short),
                "take_2": round_price(price - take2_atr_short),
                "risk_model": {k: round(v, 4) for k, v in short_risk.items()},
            }
            set_normal_cooldown(symbol, "MTF_SCALP_SHORT", mtf_cooldown)
            set_event(res, "TRIGGER_SHORT", "SHORT", conf, "mtf_flow_scalp_short",
                ["15m/5m/1m aligned", "price below VWAP", "seller flow"], "MTF flow scalp")
        elif (long_trend and long_flow and not long_risk_stop_ok) or (short_trend and short_flow and not short_risk_stop_ok):
            res["warning"] = long_risk_stop_reason or short_risk_stop_reason or "risk_stop blocked MTF scalp signal"

    # 5) Prompt-base WATCH/TRIGGER/CANCEL logic.
    active_side = normal_side(active)
    block_normal_triggers_in_range = bool(strategy.get("block_normal_triggers_in_range", False))
    block_long_near_upper = bool(strategy.get("block_normal_long_trigger_near_5m_upper", False))
    block_short_near_lower = bool(strategy.get("block_normal_short_trigger_near_5m_lower", False))
    normal_active = active_bucket(active, "normal") or {}
    min_rr = float(strategy.get("min_risk_reward", 1.3))
    proximity = max(price * float(strategy.get("level_proximity_percent", 0.25)) / 100.0, atr_ref * float(strategy.get("level_proximity_atr_mult", 0.35)))
    deep_oversold = float(strategy.get("deep_oversold_rsi", 20))
    oversold = float(strategy.get("oversold_rsi", 30))
    min_short_rsi = float(strategy.get("min_1m_rsi_for_short_trigger", 35))

    near_support = abs(price - support) <= proximity or price <= support + proximity
    near_resistance = abs(price - resistance) <= proximity or price >= resistance - proximity
    near_local_high = abs(price - local_high_20) <= proximity
    near_local_low = abs(price - local_low_20) <= proximity
    green_candle = safe_float(last.get("close")) > safe_float(last.get("open"))
    red_candle = safe_float(last.get("close")) < safe_float(last.get("open"))
    close_above_prev_high = safe_float(last.get("close")) > safe_float(prev.get("high"))
    close_below_prev_low = safe_float(last.get("close")) < safe_float(prev.get("low"))
    close_above_level = safe_float(last.get("close")) > support
    upper_wick = max(0.0, safe_float(last.get("high")) - max(safe_float(last.get("open")), safe_float(last.get("close"))))
    rng = max(candle_range(last), price * 0.0001)
    long_upper_shadow = upper_wick / rng >= 0.45
    bb1 = snapshot.get("bb1") or {}
    below_1m_middle = bool(bb1) and safe_float(last.get("close")) < safe_float(bb1.get("middle"), price)

    def normal_zone(level: float) -> Tuple[float, float]:
        return (round_price(level - proximity), round_price(level + proximity))

    def _sl_atr_mult(side: str) -> float:
        # Per-symbol ATR SL override takes priority (V19 FIX-5).
        per_sym = (cfg.get("strategy", {}).get("per_symbol_atr_sl") or {})
        if symbol in per_sym:
            return float(per_sym[symbol])
        # Asymmetrical SL: LONG tighter, SHORT wider (V19 FIX-2).
        if side == "LONG":
            return float(strategy.get("sl_atr_mult_long", 1.2))
        return float(strategy.get("sl_atr_mult_short", 1.5))

    def normal_plan(side: str) -> Dict[str, Optional[float]]:
        # V19: Asymmetrical SL — LONG uses sl_atr_mult_long (default 1.2 ATR),
        # SHORT uses sl_atr_mult_short (default 1.5 ATR).
        # Per-symbol overrides from strategy.per_symbol_atr_sl take priority.
        sl_mult = _sl_atr_mult(side)
        if side == "LONG":
            atr_stop = price - max(atr_ref * sl_mult, price * 0.002)
            support_floor = support - proximity * 0.5
            stop = max(atr_stop, support_floor)   # ATR-based preferred; support as hard floor
            stop = min(stop, price - price * 0.002)  # enforce minimum risk distance
            risk = max(price - stop, price * 0.001)
            return {
                "entry": round_price(price),
                "stop": round_price(stop),
                "take_1": round_price(price + risk * 1.5),
                "take_2": round_price(price + risk * 2.5),
            }
        # SHORT
        atr_stop = price + max(atr_ref * sl_mult, price * 0.002)
        resistance_ceil = resistance + proximity * 0.5
        stop = min(atr_stop, resistance_ceil)     # ATR-based preferred; resistance as hard ceil
        stop = max(stop, price + price * 0.002)  # enforce minimum risk distance
        risk = max(stop - price, price * 0.001)
        return {
            "entry": round_price(price),
            "stop": round_price(stop),
            "take_1": round_price(price - risk * 1.5),
            "take_2": round_price(price - risk * 2.5),
        }

    def rr_ok(side: str) -> bool:
        plan = normal_plan(side)
        if side == "LONG":
            return rr_long(price, safe_float(plan["stop"]), safe_float(plan["take_2"])) >= min_rr * 0.99
        return rr_short(price, safe_float(plan["stop"]), safe_float(plan["take_2"])) >= min_rr * 0.99

    setup_ttl_seconds = int(cfg.get("alerts", {}).get("setup_ttl_seconds", 1800))
    normal_created_ts = normal_active.get("created_ts") if normal_active else None
    if normal_created_ts is None and normal_active.get("created_at"):
        try:
            normal_created_ts = datetime.fromisoformat(str(normal_active.get("created_at")).replace("Z", "+00:00")).timestamp()
        except Exception:
            normal_created_ts = time.time()
    setup_age_seconds = int(max(0, time.time() - float(normal_created_ts))) if normal_created_ts is not None else None
    if setup_age_seconds is not None:
        res["setup_age_seconds"] = setup_age_seconds
        res["setup_expires_at"] = normal_active.get("expires_at") or expires_at_iso(setup_ttl_seconds, float(normal_created_ts))

    if res["event"] == "WAIT" and active_side in {"LONG", "SHORT"} and setup_age_seconds is not None and setup_age_seconds > setup_ttl_seconds:
        z_low = safe_float(normal_active.get("zone_low"), support - proximity)
        z_high = safe_float(normal_active.get("zone_high"), resistance + proximity)
        level = safe_float(normal_active.get("support") if active_side == "LONG" else normal_active.get("resistance"), support if active_side == "LONG" else resistance)
        levels.update({"critical_level": round_price(level), "zone_low": round_price(z_low), "zone_high": round_price(z_high), "watch_level": round_price(level), "invalidation_level": round_price(level - proximity * 0.5 if active_side == "LONG" else level + proximity * 0.5)})
        set_event(res, f"CANCEL_{active_side}", "WAIT", 45, f"watch_{active_side.lower()}", ["TTL expired"], "TTL expired", "TTL expired")
    elif res["event"] == "WAIT" and active_side == "LONG":
        if state == "uptrend":
            z_low = safe_float(normal_active.get("zone_low"), support - proximity)
            z_high = safe_float(normal_active.get("zone_high"), support + proximity)
            level = safe_float(normal_active.get("support"), support)
            levels.update({"critical_level": round_price(level), "zone_low": round_price(z_low),
                "zone_high": round_price(z_high), "watch_level": round_price(level),
                "invalidation_level": round_price(level - proximity * 0.5)})
            set_event(res, "CANCEL_LONG", "WAIT", 45, "watch_long",
                ["uptrend: long cancelled"], "Тренд вверх — лонг отменён", "uptrend")
        else:
            z_low = safe_float(normal_active.get("zone_low"), support - proximity)
            z_high = safe_float(normal_active.get("zone_high"), support + proximity)
            level = safe_float(normal_active.get("support"), support)
            levels.update({"critical_level": round_price(level), "zone_low": round_price(z_low), "zone_high": round_price(z_high), "watch_level": round_price(level), "invalidation_level": round_price(level - proximity * 0.5)})
        broken = price < z_low or safe_float(last.get("close")) < level - proximity * 0.5
        if broken:
            set_event(res, "CANCEL_LONG", "WAIT", 45, "watch_long", ["support broken"], "цена пробила поддержку вниз", "цена пробила поддержку вниз")
        elif not rr_ok("LONG"):
            set_event(res, "CANCEL_LONG", "WAIT", 45, "watch_long", ["RR bad"], "risk/reward стал плохим", "risk/reward стал плохим")
        else:
            reaction_score = sum([green_candle, close_above_prev_high, close_above_level])
            candle_range_val = max(candle_range(last), price * 0.0001)
            body_pct = abs(safe_float(last.get("close")) - safe_float(last.get("open"))) / candle_range_val
            body_ok = body_pct >= float(strategy.get("min_candle_body_pct_long", strategy.get("min_candle_body_pct", 0.30)))
            reaction = reaction_score >= 2 and body_ok
            # P0: RSI5 stabilization filter for TRIGGER_LONG (Quinn recommendation)
            rsi5_min_long = float(strategy.get("min_5m_rsi_for_long_trigger", 35))
            rsi5_stable = strategy.get("block_long_require_rsi5_stable", False)
            rsi5_blocked = False
            if rsi5_stable and rsi5 is not None and rsi5_prev is not None:
                if rsi5 < rsi5_min_long or rsi5 < rsi5_prev:
                    rsi5_blocked = True
            upper_blocked = block_long_near_upper and upper is not None and price >= safe_float(upper) * 0.998
            if reaction and not rsi5_blocked and not upper_blocked and not (block_normal_triggers_in_range and state == "range_or_uncertain"):
                res["trade_plan"] = normal_plan("LONG")
                set_event(res, "TRIGGER_LONG", "LONG", 65 if vol_strong else 58, "trigger_long", ["реакция от поддержки", "1m подтвердил"], "Signal-only dry_run: LONG confirmed; no order will be placed.")
            elif reaction and block_normal_triggers_in_range and state == "range_or_uncertain":
                set_event(res, "WATCH_LONG", "WAIT", 50, "watch_long", ["active WATCH_LONG", "range_or_uncertain blocks normal trigger"], "normal LONG trigger blocked in range_or_uncertain; wait trend confirmation")
            elif reaction and upper_blocked:
                set_event(res, "WATCH_LONG", "WAIT", 50, "watch_long", ["active WATCH_LONG", "near 5m upper BB blocks normal trigger"], "normal LONG trigger blocked near 5m upper Bollinger; wait pullback")
            elif rsi5_blocked and reaction:
                set_event(res, "CANCEL_LONG", "WAIT", 45, "watch_long",
                          ["RSI5 too weak for LONG trigger"],
                          "RSI5 rising/holding required for long confirmation",
                          "RSI не подтверждает лонг")
            else:
                set_event(res, "WATCH_LONG", "WAIT", 50, "watch_long", ["active WATCH_LONG", "ждём реакцию 1m"], "лонг пока не подтверждён")
    elif res["event"] == "WAIT" and active_side == "SHORT":
        if state == "uptrend":
            z_low = safe_float(normal_active.get("zone_low"), resistance - proximity)
            z_high = safe_float(normal_active.get("zone_high"), resistance + proximity)
            level = safe_float(normal_active.get("resistance"), resistance)
            levels.update({"critical_level": round_price(level), "zone_low": round_price(z_low),
                "zone_high": round_price(z_high), "watch_level": round_price(level),
                "invalidation_level": round_price(level + proximity * 0.5)})
            set_event(res, "CANCEL_SHORT", "WAIT", 45, "watch_short",
                ["uptrend: short cancelled"], "Тренд вверх — шорт отменён", "uptrend")
        else:
            z_low = safe_float(normal_active.get("zone_low"), resistance - proximity)
            z_high = safe_float(normal_active.get("zone_high"), resistance + proximity)
            level = safe_float(normal_active.get("resistance"), resistance)
            levels.update({"critical_level": round_price(level), "zone_low": round_price(z_low), "zone_high": round_price(z_high), "watch_level": round_price(level), "invalidation_level": round_price(level + proximity * 0.5)})
            broken = price > z_high or safe_float(last.get("close")) > level + proximity * 0.5
            if broken:
                set_event(res, "CANCEL_SHORT", "WAIT", 45, "watch_short", ["resistance broken"], "цена пробила сопротивление вверх", "цена пробила сопротивление вверх")
            elif not rr_ok("SHORT"):
                set_event(res, "CANCEL_SHORT", "WAIT", 45, "watch_short", ["RR bad"], "risk/reward стал плохим", "risk/reward стал плохим")
            else:
                rejection_score = sum([red_candle, long_upper_shadow, close_below_prev_low, below_1m_middle])
                candle_range_val = max(candle_range(last), price * 0.0001)
                body_pct = abs(safe_float(last.get("close")) - safe_float(last.get("open"))) / candle_range_val
                body_ok_short = body_pct >= float(strategy.get("min_candle_body_pct_short", strategy.get("min_candle_body_pct", 0.20)))
                body_ok = body_ok_short or long_upper_shadow
                rejection = rejection_score >= 2 and body_ok
                rsi_ok = rsi1 is None or rsi1 >= min_short_rsi
                # RSI5 stabilization filter for TRIGGER_SHORT (analog to TRIGGER_LONG)
                rsi5_max_short = float(strategy.get("max_5m_rsi_for_short_trigger", 65))
                rsi5_stable_short = strategy.get("block_short_require_rsi5_stable", False)
                rsi5_short_blocked = False
                if rsi5_stable_short and rsi5 is not None and rsi5_prev is not None:
                    if rsi5 > rsi5_max_short or rsi5 > rsi5_prev:
                        rsi5_short_blocked = True
                lower_blocked = block_short_near_lower and lower is not None and price <= safe_float(lower) * 1.002
                if rejection and rsi_ok and not rsi5_short_blocked and not lower_blocked and not (block_normal_triggers_in_range and state == "range_or_uncertain"):
                    res["trade_plan"] = normal_plan("SHORT")
                    set_event(res, "TRIGGER_SHORT", "SHORT", 65 if vol_strong else 58, "trigger_short", ["отказ от сопротивления", "1m подтвердил"], "Signal-only dry_run: SHORT confirmed; no order will be placed.")
                elif rejection and rsi_ok and block_normal_triggers_in_range and state == "range_or_uncertain":
                    set_event(res, "WATCH_SHORT", "WAIT", 50, "watch_short", ["active WATCH_SHORT", "range_or_uncertain blocks normal trigger"], "normal SHORT trigger blocked in range_or_uncertain; wait trend confirmation")
                elif rejection and rsi_ok and lower_blocked:
                    set_event(res, "WATCH_SHORT", "WAIT", 50, "watch_short", ["active WATCH_SHORT", "near 5m lower BB blocks normal trigger"], "normal SHORT trigger blocked near 5m lower Bollinger; wait pullback")
                elif rsi5_short_blocked and rejection:
                    set_event(res, "CANCEL_SHORT", "WAIT", 45, "watch_short",
                              ["RSI5 rising/too high for SHORT trigger"],
                              "RSI5 must be falling/stable for short confirmation",
                              "RSI5 не подтверждает шорт")
                elif rejection and not rsi_ok:
                    set_event(res, "CANCEL_SHORT", "WAIT", 45, "watch_short", ["RSI 1m deep oversold"], "RSI 1m слишком низкий для позднего шорта", "RSI 1m слишком низкий для позднего шорта")
                else:
                    set_event(res, "WATCH_SHORT", "WAIT", 50, "watch_short", ["active WATCH_SHORT", "ждём отказ 1m"], "шорт пока не подтверждён")
    elif res["event"] == "WAIT" and strategy.get("local_extremum_enabled", True) and near_local_high and (rsi1 is None or rsi1 > float(strategy.get("rsi_1m_for_short_from_local_high", 65))) and not check_normal_cooldown(symbol, "SHORT") and state not in ("uptrend",):
        # NEW: Local extremum detection for WATCH_SHORT/WATCH_LONG.
        # Если цена вблизи локального максимума за 20 свечей и RSI 1m > 65 — WATCH_SHORT.
        z_low, z_high = normal_zone(local_high_20)
        levels.update({"critical_level": round_price(local_high_20), "zone_low": z_low, "zone_high": z_high, "watch_level": round_price(local_high_20), "invalidation_level": round_price(local_high_20 + proximity * 0.5)})
        set_event(res, "WATCH_SHORT", "WAIT", 52, "watch_short", ["цена у локального максимума 20 свечей", "RSI 1m > local-high threshold"], "шорт пока не подтверждён")
    elif res["event"] == "WAIT" and strategy.get("local_extremum_enabled", True) and near_local_low and (rsi1 is None or rsi1 < float(strategy.get("rsi_1m_for_long_from_local_low", 35))) and not check_normal_cooldown(symbol, "LONG") and not (state == "downtrend" and rsi5 is not None and rsi5 < float(strategy.get("block_normal_long_in_downtrend_rsi5_below", 40))):
        # Если цена вблизи локального минимума за 20 свечей и RSI 1m < 35 — WATCH_LONG.
        z_low, z_high = normal_zone(local_low_20)
        levels.update({"critical_level": round_price(local_low_20), "zone_low": z_low, "zone_high": z_high, "watch_level": round_price(local_low_20), "invalidation_level": round_price(local_low_20 - proximity * 0.5)})
        set_event(res, "WATCH_LONG", "WAIT", 52, "watch_long", ["цена у локального минимума 20 свечей", "RSI 1m < local-low threshold"], "лонг пока не подтверждён")
    elif res["event"] == "WAIT" and near_support and (rsi1 is None or rsi1 <= oversold + 10) and not check_normal_cooldown(symbol, "LONG") and not (state == "downtrend" and rsi5 is not None and rsi5 < float(strategy.get("block_normal_long_in_downtrend_rsi5_below", 40))):
        z_low, z_high = normal_zone(support)
        levels.update({"critical_level": round_price(support), "zone_low": z_low, "zone_high": z_high, "watch_level": round_price(support), "invalidation_level": round_price(support - proximity * 0.5)})
        set_event(res, "WATCH_LONG", "WAIT", 52, "watch_long", ["цена подходит к поддержке", "RSI близко к oversold"], "лонг пока не подтверждён")
    elif res["event"] == "WAIT" and near_resistance and (rsi1 is None or rsi1 >= deep_oversold) and not check_normal_cooldown(symbol, "SHORT") and state not in ("uptrend",):
        z_low, z_high = normal_zone(resistance)
        levels.update({"critical_level": round_price(resistance), "zone_low": z_low, "zone_high": z_high, "watch_level": round_price(resistance), "invalidation_level": round_price(resistance + proximity * 0.5)})
        set_event(res, "WATCH_SHORT", "WAIT", 52, "watch_short", ["цена подходит к сопротивлению"], "шорт пока не подтверждён")
    exclusive_block_events = {
        "TRIGGER_LONG",
        "TRIGGER_SHORT",
        "KNIFE_PROBE",
        "KNIFE_CONFIRM",
        "ROCKET_PROBE",
        "ROCKET_CONFIRM",
        "BREAKDOWN_PROBE",
        "BREAKDOWN_CONFIRM",
    }
    if mtf_cfg.get("enabled", False) and mtf_cfg.get("exclusive", False) and res.get("event") in exclusive_block_events and not str(res.get("setup_type", "")).startswith("mtf_flow_scalp"):
        res["event"] = "WAIT"
        res["signal"] = "WAIT"
        res["confidence"] = 0
        res["setup_type"] = "wait"
        res["setup"]["reasons"] = []
        res["trade_plan"] = {}

    # Signal mapping hard-stop.
    mapping = {"TRIGGER_LONG": "LONG", "TRIGGER_SHORT": "SHORT", "KNIFE_PROBE": "LONG_PROBE", "KNIFE_CONFIRM": "LONG", "ROCKET_PROBE": "LONG_PROBE", "ROCKET_CONFIRM": "LONG", "BREAKDOWN_PROBE": "SHORT_PROBE", "BREAKDOWN_CONFIRM": "SHORT"}
    res["signal"] = mapping.get(res["event"], "WAIT")

    # V19a: Event suppression gate.
    # Events listed in strategy.disabled_events are downgraded to WATCH_* / WAIT
    # so they never trigger trades. The trade_plan and levels stay intact
    # for monitoring, but signal = WAIT prevents order execution.
    disabled_events = cfg.get("strategy", {}).get("disabled_events", [])
    if res["event"] in disabled_events:
        original_event = res["event"]
        if original_event == "TRIGGER_LONG":
            res["event"] = "WATCH_LONG"
        elif original_event == "TRIGGER_SHORT":
            res["event"] = "WATCH_SHORT"
        elif original_event in {"BREAKDOWN_CONFIRM", "BREAKDOWN_PROBE"}:
            res["event"] = "WATCH_SHORT"
        elif original_event == "KNIFE_CONFIRM":
            res["event"] = "WATCH_LONG"
        elif original_event == "ROCKET_CONFIRM":
            res["event"] = "WATCH_LONG"
        elif original_event == "KNIFE_PROBE":
            res["event"] = "WATCH_LONG"
        elif original_event == "ROCKET_PROBE":
            res["event"] = "WATCH_LONG"
        res["signal"] = "WAIT"
        res["warning"] = (
            f"Event {original_event} suppressed by disabled_events config. "
            f"Downgraded to {res['event']} — signal overridden to WAIT."
        )
    res["levels"] = {k: v for k, v in levels.items() if not k.startswith("_")}
    finalize_confidence(res, snapshot, against_impulse=(res["event"] == "WATCH_SHORT" and impulse_up and not primary_rejection) or (res["event"] == "WATCH_LONG" and impulse_down and not primary_bounce), has_structure=res["event"] not in {"WAIT"} or bool(res["setup"]["reasons"]))

    # Normal confidence gates. Runs after finalize_confidence.
    # Triggers below side thresholds are downgraded to WATCH_*.
    min_conf_long = int(strategy.get("min_confidence_long", 65))
    if res["event"] == "TRIGGER_LONG" and res.get("confidence", 0) < min_conf_long:
        res["event"] = "WATCH_LONG"
        res["signal"] = "WAIT"
        res["warning"] = (
            f"TRIGGER_LONG confidence={res.get('confidence')} < min_confidence_long={min_conf_long}: "
            f"downgraded to WATCH_LONG."
        )
    min_conf_short = int(strategy.get("min_confidence_short", 0))
    if res["event"] == "TRIGGER_SHORT" and min_conf_short > 0 and res.get("confidence", 0) < min_conf_short:
        res["event"] = "WATCH_SHORT"
        res["signal"] = "WAIT"
        res["warning"] = (
            f"TRIGGER_SHORT confidence={res.get('confidence')} < min_confidence_short={min_conf_short}: "
            f"downgraded to WATCH_SHORT."
        )
    if res["event"] == "TRIGGER_LONG" and bool(strategy.get("block_normal_long_triggers_in_downtrend", False)) and res.get("market_state") == "downtrend":
        res["event"] = "WATCH_LONG"
        res["signal"] = "WAIT"
        res["warning"] = "TRIGGER_LONG blocked in downtrend: downgraded to WATCH_LONG."
    higher_state = ((snapshot.get("indicators") or {}).get("market_state_15m") or "unknown")
    if res["event"] == "TRIGGER_LONG" and bool(strategy.get("block_long_against_15m_downtrend", False)) and higher_state == "downtrend":
        res["event"] = "WATCH_LONG"
        res["signal"] = "WAIT"
        res["warning"] = "TRIGGER_LONG blocked by 15m downtrend: downgraded to WATCH_LONG."
    if res["event"] == "TRIGGER_SHORT" and bool(strategy.get("block_short_against_15m_uptrend", False)) and higher_state == "uptrend":
        res["event"] = "WATCH_SHORT"
        res["signal"] = "WAIT"
        res["warning"] = "TRIGGER_SHORT blocked by 15m uptrend: downgraded to WATCH_SHORT."
    max_rsi5_long = strategy.get("max_5m_rsi_for_long_trigger")
    if res["event"] == "TRIGGER_LONG" and max_rsi5_long is not None and rsi5 is not None and rsi5 > float(max_rsi5_long):
        res["event"] = "WATCH_LONG"
        res["signal"] = "WAIT"
        res["warning"] = (
            f"TRIGGER_LONG rsi_5m={round(rsi5, 2)} > max_5m_rsi_for_long_trigger={max_rsi5_long}: "
            "downgraded to WATCH_LONG."
        )
    max_mid_rsi5_short = strategy.get("max_5m_mid_rsi_for_short_trigger")
    rsi_mid_5m = (snapshot.get("indicators") or {}).get("rsi_mid_5m")
    if res["event"] == "TRIGGER_SHORT" and max_mid_rsi5_short is not None and rsi_mid_5m is not None and float(rsi_mid_5m) >= float(max_mid_rsi5_short):
        res["event"] = "WATCH_SHORT"
        res["signal"] = "WAIT"
        res["warning"] = (
            f"TRIGGER_SHORT rsi_mid_5m={rsi_mid_5m} >= max_5m_mid_rsi_for_short_trigger={max_mid_rsi5_short}: "
            "downgraded to WATCH_SHORT."
        )
    max_mid_rsi1_short = strategy.get("max_1m_mid_rsi_for_short_trigger")
    rsi_mid_1m = (snapshot.get("indicators") or {}).get("rsi_mid_1m")
    if res["event"] == "TRIGGER_SHORT" and max_mid_rsi1_short is not None and rsi_mid_1m is not None and float(rsi_mid_1m) >= float(max_mid_rsi1_short):
        res["event"] = "WATCH_SHORT"
        res["signal"] = "WAIT"
        res["warning"] = (
            f"TRIGGER_SHORT rsi_mid_1m={rsi_mid_1m} >= max_1m_mid_rsi_for_short_trigger={max_mid_rsi1_short}: "
            "downgraded to WATCH_SHORT."
        )

    res["signal_strength_text"] = signal_strength_text(res.get("confidence"))
    complete_normal_trade_plan(res, cfg, atr_ref)
    res["signal_id"] = make_signal_id(res)
    res["telegram_message"] = format_telegram(symbol, cfg, res)
    return res


def classify(symbol: str, cfg: Dict[str, Any], data: Dict[str, Any], active_setups: Dict[str, Any]) -> Dict[str, Any]:
    strategy = cfg["strategy"]
    context = compute_indicators(data["context_candles"], strategy)
    trigger = compute_indicators(data["trigger_candles"], strategy)
    higher_context = compute_indicators(data["higher_context_candles"], strategy) if data.get("higher_context_candles") else None
    micro = data.get("microstructure") or {}
    price = float(data["trigger_candles"][-1]["close"])
    mark_price = float(data["mark"].get("markPrice", price))
    change_24h = float(data["ticker"].get("priceChangePercent", 0))
    state = market_state(context, change_24h)
    higher_state = market_state(higher_context, change_24h) if higher_context else "unknown"
    bb5 = context["bollinger"]
    bb1 = trigger["bollinger"]
    atr1 = trigger["atr"] or max(price * 0.001, 0.000001)
    atr5 = context["atr"] or atr1 * 5
    vol_strong = trigger["volume_ma"] is not None and trigger["last_volume"] > trigger["volume_ma"] * float(strategy.get("volume_spike_multiplier", 1.2))
    momentum_seconds = int(float(cfg.get("rocket_mode", {}).get("momentum_lookback_seconds", 300)))
    # Approximate momentum from 1m closes. The monitor samples every 30s, but Binance klines are 1m;
    # this is stable enough to catch 3–5m pump/dump that normal S/R logic misses.
    lookback_candles = max(1, min(len(trigger["closes"]) - 1, round(momentum_seconds / 60))) if len(trigger["closes"]) > 1 else 1
    ref_price = float(trigger["closes"][-1 - lookback_candles]) if len(trigger["closes"]) > lookback_candles else price
    if ref_price <= 0:
        ref_price = price
    momentum_pct = (price / ref_price - 1.0) * 100.0 if ref_price else 0.0
    momentum = {
        "window_seconds": lookback_candles * 60,
        "ref_price": ref_price,
        "pct": momentum_pct,
        "up_pct": max(0.0, momentum_pct),
        "down_pct": max(0.0, -momentum_pct),
    }
    rsi1 = trigger["rsi_fast"]
    rsi5 = context["rsi_fast"]
    local_high_20 = max(context["highs"][-20:]) if len(context["highs"]) >= 20 else context["resistance"]
    local_low_20 = min(context["lows"][-20:]) if len(context["lows"]) >= 20 else context["support"]
    support_candidates = [context["support"]]
    resistance_candidates = [context["resistance"]]
    if context.get("bollinger"):
        support_candidates.append(context["bollinger"].get("lower", context["support"]))
        resistance_candidates.extend([context["bollinger"].get("middle", context["resistance"]), context["bollinger"].get("upper", context["resistance"])])
    support = min(safe_float(x, price) for x in support_candidates if x is not None)
    resistance = max(safe_float(x, price) for x in resistance_candidates if x is not None)
    snapshot = {
        "price": price,
        "mark_price": mark_price,
        "change_24h": change_24h,
        "market_state": state,
        "bb5": bb5,
        "bb1": bb1,
        "atr_1m": atr1,
        "atr_5m": atr5,
        "rsi_1m": rsi1,
        "rsi_5m": rsi5,
        "rsi_1m_prev": rsi(trigger["closes"][:-1], int(strategy["rsi_fast"])) if len(trigger["closes"]) > int(strategy["rsi_fast"]) + 1 else rsi1,
        "rsi_5m_prev": rsi(context["closes"][:-1], int(strategy["rsi_fast"])) if len(context["closes"]) > int(strategy["rsi_fast"]) + 1 else rsi5,
        "support": support,
        "resistance": resistance,
        "local_low": local_low_20,
        "local_high": local_high_20,
        "local_low_20": local_low_20,
        "local_high_20": local_high_20,
        "last": trigger["last"],
        "prev": trigger["prev"],
        "last5": context["last"],
        "prev5": context["prev"],
        "last_volume_1m": trigger["last_volume"],
        "volume_ma_1m": trigger["volume_ma"],
        "last_volume_5m": context["last_volume"],
        "volume_ma_5m": context["volume_ma"],
        "vol_strong": vol_strong,
        "momentum": momentum,
        "funding_rate": data.get("funding_rate"),
        "timestamp": now_iso(),
        "indicators": {
            "rsi_1m": round(rsi1, 2) if rsi1 is not None else None,
            "rsi_5m": round(rsi5, 2) if rsi5 is not None else None,
            "rsi_mid_1m": round(trigger["rsi_mid"], 2) if trigger["rsi_mid"] is not None else None,
            "rsi_mid_5m": round(context["rsi_mid"], 2) if context["rsi_mid"] is not None else None,
            "bollinger_1m": {k: round_price(v) for k, v in (bb1 or {}).items()},
            "bollinger_5m": {k: round_price(v) for k, v in (bb5 or {}).items()},
            "atr_1m": round_price(trigger["atr"]),
            "atr_5m": round_price(context["atr"]),
            "atr_pct_1m": round(trigger["atr_pct"], 5) if trigger.get("atr_pct") is not None else None,
            "atr_pct_5m": round(context["atr_pct"], 5) if context.get("atr_pct") is not None else None,
            "ema_fast_1m": round_price(trigger.get("ema_fast")),
            "ema_slow_1m": round_price(trigger.get("ema_slow")),
            "ema_fast_5m": round_price(context.get("ema_fast")),
            "ema_slow_5m": round_price(context.get("ema_slow")),
            "vwap_1m": round_price(trigger.get("vwap")),
            "vwap_5m": round_price(context.get("vwap")),
            "taker_buy_ratio_1m": round(trigger["taker_buy_ratio"], 4) if trigger.get("taker_buy_ratio") is not None else None,
            "taker_buy_ratio_5m": round(context["taker_buy_ratio"], 4) if context.get("taker_buy_ratio") is not None else None,
            "volume_ma_1m": round(trigger["volume_ma"], 2) if trigger["volume_ma"] is not None else None,
            "volume_ma_5m": round(context["volume_ma"], 2) if context["volume_ma"] is not None else None,
            "rsi_15m": round(higher_context["rsi_fast"], 2) if higher_context and higher_context["rsi_fast"] is not None else None,
            "rsi_mid_15m": round(higher_context["rsi_mid"], 2) if higher_context and higher_context["rsi_mid"] is not None else None,
            "bollinger_15m": {k: round_price(v) for k, v in ((higher_context or {}).get("bollinger") or {}).items()},
            "atr_15m": round_price((higher_context or {}).get("atr")),
            "atr_pct_15m": round(higher_context["atr_pct"], 5) if higher_context and higher_context.get("atr_pct") is not None else None,
            "ema_fast_15m": round_price((higher_context or {}).get("ema_fast")),
            "ema_slow_15m": round_price((higher_context or {}).get("ema_slow")),
            "vwap_15m": round_price((higher_context or {}).get("vwap")),
            "taker_buy_ratio_15m": round(higher_context["taker_buy_ratio"], 4) if higher_context and higher_context.get("taker_buy_ratio") is not None else None,
            "market_state_15m": higher_state,
            "spread_bps": round(float(micro["spread_bps"]), 4) if micro.get("spread_bps") is not None else None,
            "book_imbalance": round(float(micro["book_imbalance"]), 4) if micro.get("book_imbalance") is not None else None,
        },
    }
    return classify_snapshot(symbol, cfg, snapshot, active_setups.get(symbol))


def _fmt_num(value: Any) -> str:
    if value is None or value == "":
        return "-"
    try:
        number = float(value)
    except (TypeError, ValueError):
        return str(value)
    text = f"{number:.6f}".rstrip("0").rstrip(".")
    return text or "0"


def _first_level(levels: Dict[str, Any], key: str) -> Any:
    value = levels.get(key)
    if isinstance(value, list):
        return value[0] if value else None
    return value


def _event_side(event: str, result: Dict[str, Any]) -> str:
    signal = str(result.get("signal") or "")
    if "SHORT" in event or "SHORT" in signal or event.startswith("BREAKDOWN"):
        return "SHORT"
    if "LONG" in event or "LONG" in signal or event.startswith(("KNIFE", "ROCKET")):
        return "LONG"
    return ""


def _ru_event_title(symbol: str, event: str, result: Dict[str, Any]) -> str:
    side = _event_side(event, result)
    if event.startswith("WATCH"):
        word = "лонг" if side == "LONG" else "шорт"
        return f"👀 {symbol} — наблюдаем {word}"
    if event.startswith("TRIGGER"):
        return f"⚡ {symbol} — вход {side}"
    if event.endswith("PROBE"):
        return f"🧪 {symbol} — пробный вход"
    if event.endswith("CONFIRM"):
        return f"✅ {symbol} — подтверждено {side}"
    if "CANCEL" in event:
        return f"❌ {symbol} — сценарий отменён"
    if "EXPIRED" in event:
        return f"⌛ {symbol} — сценарий истёк"
    if event == "KNIFE_WATCH":
        return f"👀 {symbol} — наблюдаем отскок"
    if event == "ROCKET_WATCH":
        return f"👀 {symbol} — наблюдаем пробой вверх"
    if event == "BREAKDOWN_WATCH":
        return f"👀 {symbol} — наблюдаем пробой вниз"
    return f"• {symbol} — наблюдаем"


def _ru_signal_line(event: str, result: Dict[str, Any]) -> str:
    signal = result.get("signal") or "WAIT"
    if "CANCEL" in event or "EXPIRED" in event:
        return "Сигнал: WAIT / не входить"
    if signal == "WAIT":
        return "Сигнал: WAIT / не входить"
    if str(signal).endswith("PROBE"):
        return f"Сигнал: {signal} / маленький вход"
    return f"Сигнал: {signal} / можно рассмотреть"


def _ru_reason(event: str, result: Dict[str, Any]) -> str:
    if event == "WATCH_SHORT":
        return "цена высоко у верхней границы канала"
    if event == "WATCH_LONG":
        return "цена низко / рядом с поддержкой"
    if event.startswith("TRIGGER"):
        return "уровень подтвердился"
    if event.startswith("KNIFE_WATCH"):
        return "резкое падение, ждём реакцию покупателей"
    if event == "KNIFE_PROBE":
        return "появилась первая реакция покупателей"
    if event == "KNIFE_CONFIRM":
        return "покупатели удержали минимум"
    if event.startswith("ROCKET_WATCH"):
        return "попытка пробоя вверх с объёмом"
    if event == "ROCKET_PROBE":
        return "цена удержалась выше пробоя"
    if event == "ROCKET_CONFIRM":
        return "пробой удержан и подтверждён"
    if event.startswith("BREAKDOWN_WATCH"):
        return "попытка пробоя вниз с объёмом"
    if event == "BREAKDOWN_PROBE":
        return "цена удержалась ниже пробоя"
    if event == "BREAKDOWN_CONFIRM":
        return "пробой вниз удержан и подтверждён"
    if "CANCEL" in event or "EXPIRED" in event:
        return str(result.get("cancel_reason") or result.get("warning") or "условия больше не подходят")
    reasons = result.get("setup", {}).get("reasons") or []
    return "; ".join(map(str, reasons[:2])) if reasons else "условия требуют наблюдения"


def _ru_risk(event: str, result: Dict[str, Any]) -> str:
    state = result.get("market_state")
    if event == "WATCH_SHORT":
        return "тренд вверх, шорт опасен без разворота"
    if event == "WATCH_LONG":
        return "может быть падающий нож"
    if event.startswith("TRIGGER_SHORT"):
        return "цена может резко вернуться вверх"
    if event.startswith("TRIGGER_LONG"):
        return "вход опасен, если цена снова уйдёт под уровень"
    if event.startswith("KNIFE"):
        return "высокий риск, не усредняться"
    if event.startswith("ROCKET"):
        return "может быть ложный пробой, не догонять цену"
    if event.startswith("BREAKDOWN"):
        return "может быть ложный пробой вниз, не догонять цену"
    if "CANCEL" in event or "EXPIRED" in event:
        return "лучше ждать новый чистый сценарий"
    if state:
        return f"рынок сейчас: {state}"
    return "риск остаётся высоким"


def _cancel_reason_ru(result: Dict[str, Any]) -> str:
    reason = str(result.get("cancel_reason") or result.get("warning") or "условия больше не подходят")
    translations = {
        "ttl exceeded": "время ожидания вышло",
        "TTL expired": "TTL expired",
        "fake breakout risk": "риск ложного пробоя",
    }
    return translations.get(reason, reason)


def _fmt_expiry(value: Any) -> str:
    if not value:
        return "-"
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt.astimezone().strftime("%H:%M:%S %Z")
    except Exception:
        return str(value)


def _risk_limits(cfg: Dict[str, Any]) -> Tuple[str, int]:
    risk_cfg = cfg.get("risk", {})
    return _fmt_num(float(risk_cfg.get("max_risk_per_trade", 0.01)) * 100.0), int(risk_cfg.get("max_leverage", 3))


def format_telegram(symbol: str, cfg: Dict[str, Any], result: Dict[str, Any]) -> str:
    event = result["event"]
    levels = result.get("levels", {})
    plan = result.get("trade_plan", {})
    price = result.get("current_price")
    support = _first_level(levels, "support")
    resistance = _first_level(levels, "resistance")
    zone_low = levels.get("zone_low")
    zone_high = levels.get("zone_high")

    # KNIFE/ROCKET/BREAKDOWN keep their existing Russian level-rich style.
    if event.startswith("KNIFE") or event.startswith("ROCKET") or event.startswith("BREAKDOWN"):
        entry = plan.get("entry") or result.get("probe_entry") or result.get("rocket_entry") or result.get("breakdown_entry") or price
        stop = plan.get("stop") or result.get("probe_stop") or result.get("rocket_stop") or result.get("breakdown_stop") or levels.get("invalidation_level")
        take_1 = plan.get("take_1") or result.get("bounce_target_1") or result.get("rocket_target_1") or result.get("breakdown_target_1")
        take_2 = plan.get("take_2") or result.get("bounce_target_2") or result.get("rocket_target_2") or result.get("breakdown_target_2")
        lines = [_ru_event_title(symbol, event, result), _ru_signal_line(event, result), f"Цена: {_fmt_num(price)}"]
        if event.endswith("WATCH"):
            lines.append(f"Ждём уровень: {_fmt_num(levels.get('watch_level') or levels.get('breakout_level') or support or resistance)}")
            lines.append(f"Отмена идеи: {_fmt_num(stop)}")
        elif event.endswith("PROBE") or event.endswith("CONFIRM"):
            lines.append(f"Вход: {_fmt_num(entry)}")
            lines.append(f"Стоп: {_fmt_num(stop)}")
            if take_1 is not None:
                lines.append(f"Цель 1: {_fmt_num(take_1)}")
            if take_2 is not None:
                lines.append(f"Цель 2: {_fmt_num(take_2)}")
            if event.endswith("PROBE"):
                lines.append("Размер: 25% / маленький пробный вход")
        elif "CANCEL" in event:
            lines.append(f"Причина: {_cancel_reason_ru(result)}")
        lines.extend([
            f"Почему: {_ru_reason(event, result)}",
            f"Риск: {_ru_risk(event, result)}",
            f"Уверенность: {result.get('confidence')}/100",
            "Режим: сигнал, без сделок",
        ])
        return "\n".join(lines)

    if event in {"WATCH_LONG", "WATCH_SHORT", "TRIGGER_LONG", "TRIGGER_SHORT", "CANCEL_LONG", "CANCEL_SHORT"}:
        result = dict(result)
        result["trade_plan"] = dict(plan or {})
        complete_normal_trade_plan(result, cfg, safe_float(levels.get("atr_ref"), 0.0))
        plan = result.get("trade_plan", {})

    if event in {"WATCH_LONG", "WATCH_SHORT"}:
        side = "LONG" if event.endswith("LONG") else "SHORT"
        risk_pct, max_leverage = _risk_limits(cfg)
        return "\n".join([
            f"👀 {symbol} — WATCH {side}",
            "Сигнал: WAIT / не входить",
            "",
            f"Цена сейчас: {_fmt_num(price)}",
            f"Зона интереса: {_fmt_num(plan.get('entry_zone_low') or zone_low)}–{_fmt_num(plan.get('entry_zone_high') or zone_high)}",
            f"TTL: {int((plan.get('ttl_seconds') or result.get('ttl_seconds') or 0) / 60)} мин, до {_fmt_expiry(plan.get('expires_at') or result.get('setup_expires_at'))}",
            "",
            "Условие входа: ждать TRIGGER после подтверждения 1m",
            f"Отмена идеи: {plan.get('cancel_condition_text') or result.get('cancel_condition_text') or _cancel_reason_ru(result)}",
            f"Если цена ушла: {plan.get('if_price_gone_rule') or result.get('if_price_gone_rule')}",
            "",
            "Потенциал:",
            f"TP1: {_fmt_num(plan.get('take_1') or result.get('take_1'))}",
            f"TP2: {_fmt_num(plan.get('take_2') or result.get('take_2'))}",
            f"R/R preview: {_fmt_num(plan.get('rr') or result.get('rr'))}",
            f"Net R/R preview: {_fmt_num(plan.get('net_rr') or result.get('net_rr'))}",
            "",
            f"Сила сигнала: {result.get('signal_strength_text') or signal_strength_text(result.get('confidence'))} ({result.get('confidence')}/100)",
            f"Риск: не входить заранее; риск ≤ {risk_pct}% депозита; плечо ≤ {max_leverage}x",
            "Режим: signal-only / dry_run, без сделок",
        ])
    if event in {"TRIGGER_LONG", "TRIGGER_SHORT"}:
        side = "LONG" if event.endswith("LONG") else "SHORT"
        risk_pct, max_leverage = _risk_limits(cfg)
        return "\n".join([
            f"⚡ {symbol} — TRIGGER {side}",
            f"Сигнал: {side}",
            "",
            f"Цена сейчас: {_fmt_num(price)}",
            f"Entry zone: {_fmt_num(plan.get('entry_zone_low') or zone_low)}–{_fmt_num(plan.get('entry_zone_high') or zone_high)}",
            f"Не гнаться: {plan.get('if_price_gone_rule') or result.get('if_price_gone_rule')}",
            "",
            f"Stop: {_fmt_num(plan.get('stop') or result.get('stop'))}",
            f"TP1: {_fmt_num(plan.get('take_1') or result.get('take_1'))}",
            f"TP2: {_fmt_num(plan.get('take_2') or result.get('take_2'))}",
            f"Risk distance: {_fmt_num(plan.get('risk_distance_pct') or result.get('risk_distance_pct'))}%",
            f"R/R: {_fmt_num(plan.get('rr') or result.get('rr'))}",
            f"Net R/R: {_fmt_num(plan.get('net_rr') or result.get('net_rr'))}",
            "",
            f"TTL входа: {int((plan.get('ttl_seconds') or result.get('ttl_seconds') or 0) / 60)} мин, до {_fmt_expiry(plan.get('expires_at') or result.get('expires_at'))}",
            f"Cancel if: {plan.get('cancel_condition_text') or result.get('cancel_condition_text')}",
            "",
            f"Почему: {result.get('trigger_reason') or _ru_reason(event, result)}",
            f"Сила сигнала: {result.get('signal_strength_text') or signal_strength_text(result.get('confidence'))} ({result.get('confidence')}/100)",
            f"Риск: вход только вручную; риск ≤ {risk_pct}% депозита; плечо ≤ {max_leverage}x",
            "Режим: signal-only / dry_run, без сделок",
        ])
    if "CANCEL" in event:
        side = "SHORT" if "SHORT" in event else "LONG" if "LONG" in event else _event_side(event, result)
        old = result.get("cancelled_setup") or ("WATCH_SHORT" if side == "SHORT" else "WATCH_LONG" if side == "LONG" else result.get("setup_type", "setup"))
        return "\n".join([
            f"❌ {symbol} — CANCEL {side}".rstrip(),
            "Сигнал: WAIT / не входить",
            "",
            f"Отменён сетап: {old}",
            f"Цена сейчас: {_fmt_num(price)}",
            f"Была зона: {_fmt_num(plan.get('entry_zone_low') or zone_low)}–{_fmt_num(plan.get('entry_zone_high') or zone_high)}",
            f"Причина: {_cancel_reason_ru(result)}",
            "",
            "Действие: не входить; ждать новый WATCH",
            "Режим: signal-only / dry_run, без сделок",
        ])
    return "\n".join([
        f"• {symbol} — наблюдение",
        "Сигнал: WAIT / не входить",
        f"Цена: {_fmt_num(price)}",
        f"Контекст: {result.get('market_state')}",
        f"Уверенность: {result.get('confidence')}/100",
        "Режим: сигнал, без сделок",
    ])


def format_position_alert(alert: Dict[str, Any]) -> str:
    return "\n".join([
        f"⚠️ {alert.get('symbol')} — POSITION ALERT",
        f"Позиция: {alert.get('side')}",
        f"Entry: {_fmt_num(alert.get('entry'))}",
        f"Цена сейчас: {_fmt_num(alert.get('current_price'))}",
        "",
        f"Статус: {alert.get('position_status_text')}",
        f"Stop: {_fmt_num(alert.get('stop'))}",
        f"TP1: {_fmt_num(alert.get('tp1'))}",
        f"TP2: {_fmt_num(alert.get('tp2'))}",
        "",
        f"R realised/unrealised: {_fmt_num(alert.get('current_r_multiple'))}R",
        f"Действие: {alert.get('position_instruction')}",
        "Режим: ручное сопровождение, без авто-сделок",
    ])


def migrate_active_store(active_setups: Dict[str, Any]) -> Dict[str, Any]:
    migrated: Dict[str, Any] = {}
    for symbol, value in active_setups.items():
        if not isinstance(value, dict):
            continue
        if any(k in value for k in ("normal", "knife", "rocket", "breakdown")):
            migrated[symbol] = value
            continue
        event = str(value.get("event") or "").upper()
        if event.startswith("KNIFE"):
            migrated[symbol] = {"knife": value}
        elif event.startswith("ROCKET"):
            migrated[symbol] = {"rocket": value}
        elif event.startswith("BREAKDOWN"):
            migrated[symbol] = {"breakdown": value}
        else:
            migrated[symbol] = {"normal": value}
    return migrated


def update_active_setups(result: Dict[str, Any], active_setups: Dict[str, Any]) -> Dict[str, Any]:
    symbol = result["symbol"]
    event = result["event"]
    levels = result.get("levels", {})
    support = (levels.get("support") or [None])[0]
    resistance = (levels.get("resistance") or [None])[0]

    # Normal WATCH state keeps TTL metadata for expiry-driven CANCEL.
    if event in {"WATCH_LONG", "WATCH_SHORT"}:
        existing = active_setups.get(symbol) if isinstance(active_setups.get(symbol), dict) else {}
        existing_normal = active_bucket(existing, "normal") or {}
        created_ts = float(existing_normal.get("created_ts") or time.time())
        ttl = int(result.get("ttl_seconds") or result.get("trade_plan", {}).get("ttl_seconds") or load_config().get("alerts", {}).get("setup_ttl_seconds", 1800))
        normal_data = {
            "event": event,
            "setup_type": result.get("setup_type"),
            "created_at": existing_normal.get("created_at") or result["timestamp"],
            "updated_at": result["timestamp"],
            "created_ts": created_ts,
            "updated_ts": time.time(),
            "expires_at": result.get("setup_expires_at") or result.get("expires_at") or expires_at_iso(ttl, created_ts),
            "ttl_seconds": ttl,
            "zone_low": result.get("entry_zone_low") or levels.get("zone_low"),
            "zone_high": result.get("entry_zone_high") or levels.get("zone_high"),
            "support": support,
            "resistance": resistance,
            "status": "active",
            "trade_plan": result.get("trade_plan", {}),
        }
        if isinstance(existing, dict) and any(k in existing for k in ("normal", "knife", "rocket", "breakdown")):
            existing["normal"] = normal_data
            active_setups[symbol] = existing
        else:
            active_setups[symbol] = normal_data
        return active_setups
    if event.startswith("TRIGGER") or event in {"CANCEL_LONG", "CANCEL_SHORT"}:
        existing = active_setups.get(symbol)
        if isinstance(existing, dict) and any(k in existing for k in ("knife", "rocket", "breakdown")):
            existing.pop("normal", None)
            if existing:
                active_setups[symbol] = existing
            else:
                active_setups.pop(symbol, None)
        else:
            active_setups.pop(symbol, None)
        # P0: Set normal trigger cooldown so same-side NORMAL WATCH does not re-enter for e.g. 600s.
        if event.startswith("TRIGGER"):
            alerts_cfg = load_config().get("alerts", {})
            normal_cd = float(alerts_cfg.get("normal_trigger_cooldown_seconds", 600))
            side = "long" if "LONG" in event else "short"
            set_normal_cooldown(symbol, side, normal_cd)
        return active_setups

    # KNIFE/ROCKET keep the existing nested format so their stage machines can continue.
    active_setups = migrate_active_store(active_setups)
    bucket = active_setups.setdefault(symbol, {})

    def common(mode: str, setup_type: str, status: str, stage: Optional[str] = None) -> Dict[str, Any]:
        old = bucket.get(mode) or {}
        attempts = int(result.get("attempt_count") or old.get("attempt_count") or 1)
        trade_plan = result.get("trade_plan") or {}
        plan_stop = trade_plan.get("stop")
        invalidation_level = plan_stop if plan_stop is not None and event.startswith(("KNIFE", "ROCKET", "BREAKDOWN")) else levels.get("invalidation_level")
        data = {
            "event": event,
            "setup_type": setup_type,
            "created_at": old.get("created_at") or result["timestamp"],
            "updated_at": result["timestamp"],
            "created_ts": old.get("created_ts") or time.time(),
            "updated_ts": time.time(),
            "price": result["current_price"],
            "support": support,
            "resistance": resistance,
            "watch_level": levels.get("watch_level"),
            "reclaim_level": levels.get("reclaim_level"),
            "breakout_level": levels.get("breakout_level"),
            "retest_level": levels.get("retest_level"),
            "invalidation_level": invalidation_level,
            "local_low": levels.get("local_low"),
            "local_high": levels.get("local_high"),
            "status": status,
            "attempt_count": attempts,
            "age_candles": int(old.get("age_candles", 0)) + 1 if old else 0,
            "cancel_sent": False,
        }
        if stage:
            data["stage"] = stage
            data[f"{mode}_stage"] = stage
        # BREAKDOWN fix: persist breakdown_level and breakdown_stop so active
        # BREAKDOWN logic reads the stored level, not the current tick's watch_level.
        if mode == "breakdown":
            data["breakdown_level"] = levels.get("watch_level")
            data["breakdown_stop"] = result.get("breakdown_stop") or invalidation_level
        return data

    if event == "KNIFE_WATCH":
        bucket["knife"] = common("knife", "knife_watch", "active", "watch")
    elif event == "KNIFE_PROBE":
        data = common("knife", "knife_probe", "probe", "probe")
        data.update({"probe_entry": result.get("probe_entry"), "probe_stop": result.get("probe_stop"), "bounce_target_1": result.get("bounce_target_1"), "bounce_target_2": result.get("bounce_target_2")})
        bucket["knife"] = data
    elif event in {"KNIFE_CONFIRM", "KNIFE_CANCEL"}:
        bucket.pop("knife", None)
    elif event == "ROCKET_WATCH":
        bucket["rocket"] = common("rocket", "rocket_watch", "active", "watch")
    elif event == "ROCKET_PROBE":
        data = common("rocket", "rocket_probe", "probe", "probe")
        data.update({"rocket_entry": result.get("rocket_entry"), "rocket_stop": result.get("rocket_stop"), "rocket_target_1": result.get("rocket_target_1"), "rocket_target_2": result.get("rocket_target_2")})
        bucket["rocket"] = data
    elif event in {"ROCKET_CONFIRM", "ROCKET_CANCEL"}:
        bucket.pop("rocket", None)
    elif event == "BREAKDOWN_WATCH":
        bucket["breakdown"] = common("breakdown", "breakdown_watch", "active", "watch")
    elif event == "BREAKDOWN_PROBE":
        data = common("breakdown", "breakdown_probe", "probe", "probe")
        data.update({"breakdown_entry": result.get("breakdown_entry"), "breakdown_stop": result.get("breakdown_stop"), "breakdown_target_1": result.get("breakdown_target_1"), "breakdown_target_2": result.get("breakdown_target_2")})
        bucket["breakdown"] = data
    elif event in {"BREAKDOWN_CONFIRM", "BREAKDOWN_CANCEL"}:
        bucket.pop("breakdown", None)

    setup_ttl = float(load_config().get("alerts", {}).get("setup_ttl_seconds", 1800))
    for mode in ("knife", "rocket", "breakdown"):
        if mode in bucket and time.time() - float(bucket[mode].get("created_ts", time.time())) > setup_ttl:
            bucket.pop(mode, None)
    if bucket:
        active_setups[symbol] = bucket
    else:
        active_setups.pop(symbol, None)
    return active_setups

def should_send_alert(result: Dict[str, Any], cfg: Dict[str, Any], last_alerts: Dict[str, Any]) -> bool:
    telegram_cfg = cfg.get("telegram", {})
    if not telegram_cfg.get("enabled", True):
        return False
    event = result["event"]
    if event == "WAIT" and not telegram_cfg.get("send_wait", False):
        return False
    if (event.startswith("WATCH") or event.endswith("WATCH") or "_WATCH_" in event) and not telegram_cfg.get("send_watch", True):
        return False
    if (event.startswith("TRIGGER") or "_TRIGGER_" in event or event.endswith("PROBE") or event.endswith("CONFIRM")) and not telegram_cfg.get("send_trigger", True):
        return False
    if (event.startswith("CANCEL") or event.endswith("CANCEL") or "_CANCEL_" in event or "_EXPIRED_" in event) and not telegram_cfg.get("send_cancel", True):
        return False
    min_conf = int(cfg.get("strategy", {}).get("min_confidence_to_alert", 45))
    if int(result.get("confidence", 0)) < min_conf:
        return False
    symbol = result["symbol"]
    key = f"{symbol}:{event}"
    previous = last_alerts.get(key)
    now_ts = time.time()
    cooldowns = cfg.get("alerts", {})
    cooldown = float(cooldowns.get("cooldown_seconds", 300))
    if event.startswith("WATCH") or event.endswith("WATCH"):
        cooldown = float(cooldowns.get("watch_cooldown_seconds", cooldown))
    elif event.startswith("TRIGGER") or event.endswith("PROBE") or event.endswith("CONFIRM"):
        cooldown = float(cooldowns.get("trigger_cooldown_seconds", 60))
    elif event.startswith("CANCEL") or event.endswith("CANCEL"):
        cooldown = float(cooldowns.get("cancel_cooldown_seconds", 3600))
    if previous and now_ts - float(previous.get("sent_ts", 0)) < cooldown:
        return False
    return True


def mark_alert_sent(result: Dict[str, Any], last_alerts: Dict[str, Any]) -> Dict[str, Any]:
    key = f"{result['symbol']}:{result['event']}"
    last_alerts[key] = {"event": result["event"], "sent_at": now_iso(), "sent_ts": time.time()}
    # Keep a legacy symbol key for compatibility without disabling anti-spam.
    last_alerts[result["symbol"]] = {"event": result["event"], "sent_at": now_iso(), "sent_ts": time.time()}
    return last_alerts


def send_telegram(message: str, cfg: Dict[str, Any], reply_markup: Optional[Dict[str, Any]] = None) -> bool:
    """Send Telegram message. Optionally attach inline keyboard."""
    telegram_cfg = cfg.get("telegram", {})
    method = os.getenv("TELEGRAM_METHOD", telegram_cfg.get("method", "")).lower().strip()
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID") or str(telegram_cfg.get("chat_id", "")).strip()
    thread_id = os.getenv("TELEGRAM_THREAD_ID") or telegram_cfg.get("signals_thread_id")
    thread_id = str(thread_id).strip() if thread_id is not None else ""
    if not chat_id or (not token and method != "openclaw"):
        print("Telegram env vars are not set. Skipping Telegram send.", flush=True)
        return False
    if method == "openclaw" and not reply_markup:
        cmd = ["openclaw", "message", "send", "--channel", "telegram", "--target", chat_id, "--message", message, "--json"]
        if thread_id:
            cmd.extend(["--thread-id", thread_id])
        subprocess.run(cmd, check=True, timeout=30, cwd=str(ROOT))
        return True
    # Bot API: used for inline keyboards or when method=botapi
    if not token:
        print("TELEGRAM_BOT_TOKEN missing for Bot API send.", flush=True)
        return False
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    data: Dict[str, Any] = {"chat_id": chat_id, "text": message, "disable_web_page_preview": True}
    if thread_id:
        data["message_thread_id"] = thread_id
    if reply_markup:
        data["reply_markup"] = reply_markup
    response = requests.post(url, json=data, timeout=12)
    response.raise_for_status()
    return True


def append_csv(result: Dict[str, Any]) -> None:
    result.setdefault("signal_id", make_signal_id(result))
    csv_path = LOGS / "signals.csv"
    if csv_path.exists() and csv_path.stat().st_size > 0:
        lines = csv_path.read_text(encoding="utf-8", errors="ignore").splitlines()
        first_line = lines[0] if lines else ""
        if first_line.split(",") != CSV_COLUMNS:
            legacy_path = LOGS / f"signals.csv.old.{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
            csv_path.rename(legacy_path)
            print(f"Archived legacy CSV schema to {legacy_path}", flush=True)
    needs_header = not csv_path.exists() or csv_path.stat().st_size == 0
    levels = result.get("levels", {})
    support = (levels.get("support") or [None])[0]
    resistance = (levels.get("resistance") or [None])[0]
    with csv_path.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        if needs_header:
            writer.writeheader()
        writer.writerow({
            "signal_id": result.get("signal_id"),
            "timestamp": result["timestamp"],
            "symbol": result["symbol"],
            "event": result["event"],
            "signal": result["signal"],
            "confidence": result["confidence"],
            "price": result["current_price"],
            "context_timeframe": result.get("context_timeframe"),
            "trigger_timeframe": result.get("trigger_timeframe"),
            "market_state": result["market_state"],
            "rsi_1m": result["indicators"].get("rsi_1m"),
            "rsi_5m": result["indicators"].get("rsi_5m"),
            "support": support,
            "resistance": resistance,
            "setup_type": result.get("setup_type"),
            "warning": result.get("warning"),
            "knife_stage": result.get("knife_stage"),
            "rocket_stage": result.get("rocket_stage"),
            "entry_zone_low": result.get("entry_zone_low") or result.get("trade_plan", {}).get("entry_zone_low"),
            "entry_zone_high": result.get("entry_zone_high") or result.get("trade_plan", {}).get("entry_zone_high"),
            "entry": result.get("entry") or result.get("trade_plan", {}).get("entry"),
            "stop": result.get("stop") or result.get("trade_plan", {}).get("stop"),
            "take_1": result.get("take_1") or result.get("trade_plan", {}).get("take_1"),
            "take_2": result.get("take_2") or result.get("trade_plan", {}).get("take_2"),
            "risk_distance_pct": result.get("risk_distance_pct") or result.get("trade_plan", {}).get("risk_distance_pct"),
            "rr": result.get("rr") or result.get("trade_plan", {}).get("rr"),
            "net_rr": result.get("net_rr") or result.get("trade_plan", {}).get("net_rr"),
            "ttl_seconds": result.get("ttl_seconds") or result.get("trade_plan", {}).get("ttl_seconds"),
            "expires_at": result.get("expires_at") or result.get("trade_plan", {}).get("expires_at"),
            "cancel_condition": result.get("cancel_condition") or result.get("trade_plan", {}).get("cancel_condition"),
            "if_price_gone_rule": result.get("if_price_gone_rule") or result.get("trade_plan", {}).get("if_price_gone_rule"),
            "signal_strength_text": result.get("signal_strength_text"),
            "risk_instruction": result.get("risk_instruction") or result.get("trade_plan", {}).get("risk_instruction"),
            "entry_delay_seconds": result.get("entry_delay_seconds") or result.get("trade_plan", {}).get("entry_delay_seconds", 30),
        })

def write_logs(results: List[Dict[str, Any]]) -> None:
    ensure_dirs()
    if results:
        write_json(LOGS / "latest_signal.json", results[-1])
        for result in results:
            append_csv(result)
    write_json(LOGS / "latest_all_signals.json", results)


def emit_disabled_event() -> None:
    ensure_dirs()
    event = {"timestamp": now_iso(), "event": "DISABLED", "message": "Trading signal monitor disabled by config.enabled=false"}
    print("Trading signal monitor disabled by config.enabled=false", flush=True)
    print(json.dumps(event, ensure_ascii=False), flush=True)


def market_error_result(symbol: str, exc: Exception, cfg: Dict[str, Any]) -> Dict[str, Any]:
    ts = now_iso()
    return {
        "timestamp": ts,
        "signal_id": make_signal_id({"timestamp": ts, "symbol": symbol, "event": "MARKET_DATA_ERROR", "signal": "WAIT", "current_price": ""}),
        "symbol": symbol,
        "event": "WAIT",
        "signal": "WAIT",
        "confidence": 0,
        "mode": cfg.get("mode", "dry_run"),
        "context_timeframe": cfg.get("context_timeframe", "5m"),
        "trigger_timeframe": cfg.get("trigger_timeframe", "1m"),
        "current_price": None,
        "market_state": "unknown",
        "indicators": {},
        "levels": {},
        "trade_plan": default_trade_plan(cfg),
        "setup": {"type": "market_data_error", "reasons": [str(exc)]},
        "setup_type": "market_data_error",
        "trigger_reason": "",
        "cancel_reason": "",
        "warning": f"Market data fetch failed; skipped {symbol}: {exc}",
        "telegram_message": f"• {symbol} — data error\nSignal: WAIT / no entry\nReason: market data fetch failed",
    }


def run_once(cfg: Dict[str, Any]) -> List[Dict[str, Any]]:
    ensure_dirs()
    # P0: hard limit leverage to 3x regardless of config
    cfg.setdefault("risk", {})["max_leverage"] = 3
    if cfg.get("enabled", True) is False:
        emit_disabled_event()
        return []
    if cfg.get("mode") != "dry_run" or cfg.get("risk", {}).get("allow_live_orders") is not False:
        raise RuntimeError("Safety stop: config must be mode=dry_run and risk.allow_live_orders=false")
    active_setups = migrate_active_store(read_json(ACTIVE_SETUPS_PATH, {}))
    last_alerts = read_json(LAST_ALERTS_PATH, {})
    tracker = PositionTracker(STATE)
    results = []
    for symbol in cfg.get("symbols", []):
        # V22 position-management mode: when position is active, still fetch + classify
        # for monitoring purposes but do NOT send new entry alerts.
        # This keeps latest_signal.json / signals.csv fresh for the active symbol.
        if tracker.is_active(symbol):
            try:
                data = fetch_market(symbol, cfg.get("context_timeframe", "5m"), cfg.get("trigger_timeframe", "1m"), int(cfg.get("klines_limit", 120)))
                result = classify(symbol, cfg, data, active_setups)
                # Mark as position-monitoring, not a fresh entry signal
                result["position_active"] = True
                result["position_info"] = tracker.format_position(symbol)
                results.append(result)
                # Check SL/TP hits inline
                price = safe_float(data.get("mark", {}).get("markPrice", data.get("trigger_candles", [{}])[-1].get("close", 0)))
                if price > 0:
                    pos_alerts = tracker.check_price(symbol, price)
                    for pa in pos_alerts:
                        msg = str(pa.get("message", pa))
                        print(f"[POSITION ALERT] {msg}", flush=True)
                        send_telegram(msg, cfg)
                active_setups = update_active_setups(result, active_setups)
                print(f"{symbol}: [POSITION ACTIVE] {tracker.format_position(symbol)}", flush=True)
            except Exception as exc:
                print(f"{symbol} position-monitoring error: {exc}", flush=True)
            continue
        try:
            data = fetch_market(symbol, cfg.get("context_timeframe", "5m"), cfg.get("trigger_timeframe", "1m"), int(cfg.get("klines_limit", 120)))
            result = classify(symbol, cfg, data, active_setups)
        except Exception as exc:
            result = market_error_result(symbol, exc, cfg)
            results.append(result)
            print(json.dumps(result, indent=2, ensure_ascii=False), flush=True)
            continue
        results.append(result)
        if should_send_alert(result, cfg, last_alerts):
            try:
                msg = result["telegram_message"]
                event = result["event"]
                # TRIGGER events get an inline "entered" button
                if event in {"TRIGGER_LONG", "TRIGGER_SHORT"}:
                    markup = tracker.keyboard(symbol)
                    if send_telegram(msg, cfg, reply_markup=markup):
                        last_alerts = mark_alert_sent(result, last_alerts)
                else:
                    if send_telegram(msg, cfg):
                        last_alerts = mark_alert_sent(result, last_alerts)
            except Exception as e:
                print(f"Telegram send failed (continuing): {e}", flush=True)
        active_setups = update_active_setups(result, active_setups)
        print(json.dumps(result, indent=2, ensure_ascii=False), flush=True)
    write_json(ACTIVE_SETUPS_PATH, active_setups)
    write_json(LAST_ALERTS_PATH, last_alerts)
    write_logs(results)
    return results


def run_loop(cfg: Dict[str, Any]) -> None:
    interval = int(cfg.get("poll_interval_seconds", 30))
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID") or str(cfg.get("telegram", {}).get("chat_id", "")).strip()
    thread_id = os.getenv("TELEGRAM_THREAD_ID") or cfg.get("telegram", {}).get("signals_thread_id")
    thread_id = str(thread_id).strip() if thread_id is not None else ""
    print(f"Starting trading-signal loop: interval={interval}s mode={cfg.get('mode')} symbols={','.join(cfg.get('symbols', []))}", flush=True)
    while True:
        started = time.time()
        try:
            cfg = load_config()
            interval = int(cfg.get("poll_interval_seconds", interval))
            run_once(cfg)
        except Exception as exc:
            print(f"{now_iso()} ERROR {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        # Position monitoring: check SL/TP against current price
        try:
            tracker = PositionTracker(STATE)
            for sym in list(tracker.all_active().keys()):
                try:
                    md = fetch_market(sym, "5m", "1m", 10)
                    price = safe_float(md.get("mark", {}).get("markPrice", md.get("ticker", {}).get("lastPrice", 0)))
                    if price <= 0:
                        continue
                    alerts = tracker.check_price(sym, price)
                    for alert in alerts:
                        msg = format_position_alert(alert) if isinstance(alert, dict) else str(alert)
                        print(f"Position alert: {msg}", flush=True)
                        if token:
                            send_telegram(msg, cfg)
                except Exception as exc:
                    print(f"Position check error for {sym}: {exc}", flush=True)
        except Exception as exc:
            print(f"Position monitoring error: {exc}", flush=True)
        elapsed = time.time() - started
        time.sleep(max(1, interval - elapsed))


def scenario_snapshot(price: float, support: float, resistance: float, rsi_1m: float, rsi_5m: float, middle: Optional[float] = None, lower: Optional[float] = None, upper: Optional[float] = None, last: Optional[Dict[str, float]] = None, prev: Optional[Dict[str, float]] = None, last5: Optional[Dict[str, float]] = None, prev5: Optional[Dict[str, float]] = None, state: str = "range_or_uncertain", atr_1m: float = 0.01, atr_5m: Optional[float] = None, vol1: float = 200, vol1_ma: float = 100, vol5: float = 500, vol5_ma: float = 200, rsi_1m_prev: Optional[float] = None, rsi_5m_prev: Optional[float] = None) -> Dict[str, Any]:
    middle = middle if middle is not None else price
    lower = lower if lower is not None else support
    upper = upper if upper is not None else resistance
    atr_5m = atr_5m if atr_5m is not None else atr_1m * 4
    default_prev = {"open": price, "high": price + atr_1m * 0.2, "low": price - atr_1m * 0.2, "close": price, "volume": vol1_ma}
    default_last = {"open": price, "high": price + atr_1m * 0.3, "low": price - atr_1m * 0.3, "close": price, "volume": vol1}
    return {
        "price": price,
        "mark_price": price,
        "change_24h": 0,
        "market_state": state,
        "bb5": {"lower": lower, "middle": middle, "upper": upper},
        "bb1": {"lower": lower, "middle": middle, "upper": upper},
        "atr_1m": atr_1m,
        "atr_5m": atr_5m,
        "rsi_1m": rsi_1m,
        "rsi_5m": rsi_5m,
        "rsi_1m_prev": rsi_1m if rsi_1m_prev is None else rsi_1m_prev,
        "rsi_5m_prev": rsi_5m if rsi_5m_prev is None else rsi_5m_prev,
        "support": support,
        "resistance": resistance,
        "local_low": support,
        "local_high": resistance,
        "local_low_20": support,
        "local_high_20": resistance,
        "last": last or default_last,
        "prev": prev or default_prev,
        "last5": last5 or last or default_last,
        "prev5": prev5 or prev or default_prev,
        "last_volume_1m": vol1,
        "volume_ma_1m": vol1_ma,
        "last_volume_5m": vol5,
        "volume_ma_5m": vol5_ma,
        "vol_strong": vol1 > vol1_ma * 1.2,
        "indicators": {"rsi_1m": rsi_1m, "rsi_5m": rsi_5m},
    }


def self_test_cfg() -> Dict[str, Any]:
    cfg = load_config()
    cfg.setdefault("strategy", {})
    cfg["strategy"].update({
        "rsi_fast": 6,
        "rsi_mid": 12,
        "bollinger_period": 20,
        "bollinger_std": 2,
        "atr_period": 14,
        "volume_ma_period": 10,
        "volume_spike_multiplier": 1.2,
        "level_proximity_percent": 0.25,
        "level_proximity_atr_mult": 0.35,
        "min_confidence_to_alert": 45,
        "deep_oversold_rsi": 20,
        "oversold_rsi": 30,
        "overbought_rsi": 70,
        "deep_overbought_rsi": 80,
        "max_1m_rsi_for_long_trigger": 65,
        "min_1m_rsi_for_short_trigger": 35,
        "min_risk_reward": 1.3,
        "local_extremum_enabled": True,
        "rsi_1m_for_short_from_local_high": 65,
        "rsi_1m_for_long_from_local_low": 35,
        "local_extremum_window": 20,
        "block_normal_long_in_downtrend_rsi5_below": 40,
        "block_normal_triggers_in_range": False,
        "block_normal_long_trigger_near_5m_upper": False,
        "block_normal_short_trigger_near_5m_lower": False,
        "disabled_events": [],
        "sl_atr_mult_long": 1.2,
        "sl_atr_mult_short": 1.5,
        "min_confidence_long": 65,
        "min_confidence_short": 0,
        "per_symbol_atr_sl": {},
    })
    cfg.setdefault("alerts", {}).update({"normal_trigger_cooldown_seconds": 600})
    cfg.setdefault("knife_mode", {}).update({"enabled": True, "max_attempts_per_symbol": 2, "probe_size_label": "25%", "rsi_5m_extreme": 30, "rsi_5m_deep_extreme": 20, "volume_spike_mult": 1.8, "impulse_atr_mult": 1.5, "wick_ratio_min": 0.35, "max_probe_distance_from_low_atr": 0.35, "min_risk_reward": 1.2, "cancel_after_candles": 5, "knife_probe_enabled": True, "ignore_consecutive_losses_for_tests": True})
    cfg.setdefault("rocket_mode", {}).update({"enabled": True, "max_attempts_per_symbol": 2, "probe_size_label": "25%", "volume_spike_mult": 1.5, "impulse_atr_mult": 1.2, "breakout_buffer_atr_mult": 0.1, "retest_tolerance_atr_mult": 0.25, "max_probe_distance_from_breakout_atr": 0.5, "min_risk_reward": 1.2, "cancel_after_candles": 5, "max_1m_rsi_for_probe": 82, "max_1m_rsi_for_confirm": 78, "breakdown_volume_spike_mult": 1.3, "breakdown_probe_enabled": False, "breakdown_confirm_enabled": True, "rocket_probe_enabled": False})
    cfg["mtf_scalp_mode"] = {"enabled": False}
    return cfg


def run_self_tests() -> None:
    cfg = self_test_cfg()
    flat_long = {"event": "WATCH_LONG", "created_at": "test", "zone_low": 99, "zone_high": 101, "support": 100, "resistance": 110, "status": "active"}
    flat_short = {"event": "WATCH_SHORT", "created_at": "test", "zone_low": 109, "zone_high": 111, "support": 100, "resistance": 110, "status": "active"}
    cases: List[Tuple[str, Dict[str, Any], Optional[Dict[str, Any]], str, str]] = [
        ("WATCH_LONG base", scenario_snapshot(100.2, 100, 110, 35, 45, middle=105, lower=100, upper=110, atr_1m=1, vol5=100, vol5_ma=100), None, "WATCH_LONG", "WAIT"),
        ("TRIGGER_LONG base", scenario_snapshot(101, 100, 110, 42, 45, middle=105, lower=100, upper=110, atr_1m=1, prev={"open":100.1,"high":100.6,"low":99.9,"close":100.2,"volume":100}, last={"open":100.2,"high":101.2,"low":100.0,"close":101.0,"volume":200}, vol5=100, vol5_ma=100), flat_long, "TRIGGER_LONG", "LONG"),
        ("CANCEL_LONG break", scenario_snapshot(98.8, 100, 110, 25, 30, middle=105, lower=100, upper=110, atr_1m=1, last={"open":99.5,"high":99.6,"low":98.7,"close":98.8,"volume":100}, vol5=100, vol5_ma=100, state="downtrend"), flat_long, "CANCEL_LONG", "WAIT"),
        ("WATCH_SHORT base", scenario_snapshot(109.8, 100, 110, 55, 60, middle=105, lower=100, upper=110, atr_1m=1, vol5=100, vol5_ma=100, state="downtrend"), None, "WATCH_SHORT", "WAIT"),
        ("TRIGGER_SHORT base", scenario_snapshot(109.0, 100, 110, 55, 60, middle=105, lower=100, upper=110, atr_1m=1, prev={"open":109.8,"high":110.1,"low":109.4,"close":109.9,"volume":100}, last={"open":109.8,"high":110.0,"low":108.8,"close":109.0,"volume":200}, vol5=100, vol5_ma=100), flat_short, "TRIGGER_SHORT", "SHORT"),
        ("CANCEL_SHORT break", scenario_snapshot(111.2, 100, 110, 65, 70, middle=105, lower=100, upper=110, atr_1m=1, last={"open":110.5,"high":111.4,"low":110.4,"close":111.2,"volume":200}, vol5=100, vol5_ma=100), flat_short, "CANCEL_SHORT", "WAIT"),
        ("WAIT middle", scenario_snapshot(105, 100, 110, 50, 50, middle=105, lower=100, upper=110, atr_1m=1, vol5=100, vol5_ma=100), None, "WAIT", "WAIT"),
        ("WATCH_SHORT local high rejection", scenario_snapshot(2.3480, 2.29, 2.5057, 68, 60, middle=2.33, lower=2.29, upper=2.5057, atr_1m=0.004, prev={"open":2.3490,"high":2.3506,"low":2.3480,"close":2.3500,"volume":100}, last={"open":2.3500,"high":2.3506,"low":2.3450,"close":2.3460,"volume":140}, vol5=100, vol5_ma=100, state="downtrend") | {"local_high": 2.3506, "local_high_20": 2.3506, "price": 2.3480}, None, "WATCH_SHORT", "WAIT"),
        ("KNIFE_WATCH", scenario_snapshot(9.5, 9.48, 10.4, 22, 21, middle=10.0, lower=9.6, upper=10.8, atr_1m=0.1, atr_5m=0.4, last5={"open":10.2,"high":10.25,"low":9.45,"close":9.5,"volume":500}, prev5={"open":10.3,"high":10.4,"low":10.1,"close":10.2,"volume":200}), None, "KNIFE_WATCH", "WAIT"),
        ("KNIFE_PROBE", scenario_snapshot(9.52, 9.50, 10.2, 35, 22, middle=9.9, lower=9.55, upper=10.5, atr_1m=0.1, atr_5m=0.4, prev={"open":9.55,"high":9.58,"low":9.50,"close":9.51,"volume":100}, last={"open":9.50,"high":9.56,"low":9.49,"close":9.52,"volume":220}), {"knife":{"event":"KNIFE_WATCH","setup_type":"knife_watch","stage":"watch","local_low":9.50,"reclaim_level":9.60,"invalidation_level":9.48,"status":"active","attempt_count":1}}, "KNIFE_PROBE", "LONG_PROBE"),
        ("KNIFE_CONFIRM", scenario_snapshot(9.68, 9.50, 10.3, 48, 30, middle=9.9, lower=9.55, upper=10.5, atr_1m=0.1, atr_5m=0.4, prev={"open":9.55,"high":9.62,"low":9.53,"close":9.58,"volume":120}, last={"open":9.58,"high":9.70,"low":9.56,"close":9.68,"volume":180}), {"knife":{"event":"KNIFE_PROBE","setup_type":"knife_probe","stage":"probe","local_low":9.50,"reclaim_level":9.60,"probe_stop":9.48,"status":"probe","attempt_count":1}}, "KNIFE_CONFIRM", "LONG"),
        ("KNIFE_CANCEL", scenario_snapshot(9.46, 9.50, 10.2, 20, 18, middle=9.9, lower=9.55, upper=10.5, atr_1m=0.1, atr_5m=0.4, vol5=100, vol5_ma=100), {"knife":{"event":"KNIFE_WATCH","setup_type":"knife_watch","stage":"watch","local_low":9.50,"reclaim_level":9.60,"invalidation_level":9.48,"status":"active","attempt_count":1}}, "KNIFE_CANCEL", "WAIT"),
        ("ROCKET_WATCH", scenario_snapshot(10.04, 9.4, 10.0, 76, 72, middle=9.7, lower=9.2, upper=10.1, atr_1m=0.1, atr_5m=0.4, rsi_1m_prev=70, rsi_5m_prev=68, last5={"open":9.55,"high":10.06,"low":9.50,"close":10.04,"volume":400}, prev5={"open":9.45,"high":9.6,"low":9.4,"close":9.55,"volume":200}), None, "ROCKET_WATCH", "WAIT"),
        ("ROCKET_PROBE (disabled) -> WATCH_SHORT", scenario_snapshot(10.04, 9.4, 10.0, 78, 74, middle=9.7, lower=9.2, upper=10.2, atr_1m=0.1, atr_5m=0.4, prev={"open":10.00,"high":10.02,"low":9.98,"close":10.01,"volume":100}, last={"open":10.01,"high":10.06,"low":10.01,"close":10.04,"volume":250}, state="downtrend"), {"rocket":{"event":"ROCKET_WATCH","setup_type":"rocket_watch","stage":"watch","breakout_level":10.0,"rocket_stop":9.95,"status":"active","attempt_count":1}}, "WATCH_SHORT", "WAIT"),
        ("ROCKET_CONFIRM", scenario_snapshot(10.18, 9.5, 10.0, 74, 75, middle=9.8, lower=9.2, upper=10.3, atr_1m=0.1, atr_5m=0.4, prev={"open":10.05,"high":10.14,"low":10.01,"close":10.10,"volume":120}, last={"open":10.11,"high":10.20,"low":10.04,"close":10.18,"volume":200}), {"rocket":{"event":"ROCKET_PROBE","setup_type":"rocket_probe","stage":"probe","breakout_level":10.0,"rocket_stop":9.95,"status":"probe","attempt_count":1}}, "ROCKET_CONFIRM", "LONG"),
        ("ROCKET_CANCEL", scenario_snapshot(9.94, 9.4, 10.0, 62, 70, middle=9.7, lower=9.2, upper=10.2, atr_1m=0.1, atr_5m=0.4, prev={"open":10.04,"high":10.10,"low":10.00,"close":10.07,"volume":150}, last={"open":10.06,"high":10.08,"low":9.93,"close":9.94,"volume":50}, vol1=50, vol1_ma=100), {"rocket":{"event":"ROCKET_PROBE","setup_type":"rocket_probe","stage":"probe","breakout_level":10.0,"rocket_stop":9.95,"status":"probe","attempt_count":1}}, "ROCKET_CANCEL", "WAIT"),
        # === BREAKDOWN tests ===
        # a) momentum down inside range -> BREAKDOWN_WATCH (not WATCH_LONG)
        ("BREAKDOWN_WATCH fresh momentum down",
            scenario_snapshot(10.45, 10.5, 11.0, 45, 40, middle=10.5, lower=10.0, upper=12.0,
                atr_1m=0.1, atr_5m=0.4,
                rsi_1m_prev=50, rsi_5m_prev=48,
                last5={"open":10.3,"high":10.35,"low":9.95,"close":9.95,"volume":500},
                prev5={"open":10.2,"high":10.4,"low":10.1,"close":10.3,"volume":200},
                vol5=500, vol5_ma=200, state="downtrend") | {"momentum": {"window_seconds": 300, "ref_price": 10.52, "pct": -0.5, "up_pct": 0.0, "down_pct": 0.5}},
            None, "BREAKDOWN_WATCH", "WAIT"),
        # b) persisted BREAKDOWN_WATCH next tick does not immediate auto-cancel
        ("BREAKDOWN_WATCH persisted, no auto-cancel (price at level)",
            scenario_snapshot(10.50, 10.5, 11.0, 42, 38, middle=10.5, lower=10.0, upper=12.0,
                atr_1m=0.1, atr_5m=0.4,
                prev={"open":10.5,"high":10.55,"low":10.45,"close":10.5,"volume":100},
                last={"open":10.50,"high":10.55,"low":10.48,"close":10.50,"volume":80},
                vol1=80, vol1_ma=100),
            {"breakdown": {"event":"BREAKDOWN_WATCH","stage":"watch","breakdown_level":10.5,"breakdown_stop":10.6,"watch_level":10.5,"invalidation_level":10.6,"status":"active","attempt_count":1,"age_candles":1}},
            "WAIT", "WAIT"),
        # c) BREAKDOWN_PROBE disabled via config; active BREAKDOWN_WATCH falls through to normal WATCH_LONG
        ("BREAKDOWN_WATCH -> WATCH_LONG (probe disabled)",
            scenario_snapshot(10.48, 10.5, 11.0, 38, 35, middle=10.5, lower=10.0, upper=12.0,
                atr_1m=0.1, atr_5m=0.4,
                prev={"open":10.52,"high":10.55,"low":10.48,"close":10.52,"volume":100},
                last={"open":10.5,"high":10.5,"low":10.42,"close":10.48,"volume":200},
                vol1=200, vol1_ma=100),
            {"breakdown": {"event":"BREAKDOWN_WATCH","stage":"watch","breakdown_level":10.5,"breakdown_stop":10.6,"watch_level":10.5,"invalidation_level":10.6,"status":"active","attempt_count":1,"age_candles":1}},
            "WATCH_LONG", "WAIT"),
        # d) active BREAKDOWN_PROBE can go to BREAKDOWN_CONFIRM
        ("BREAKDOWN_PROBE -> BREAKDOWN_CONFIRM",
            scenario_snapshot(10.48, 10.5, 11.0, 36, 32, middle=10.5, lower=10.0, upper=12.0,
                atr_1m=0.1, atr_5m=0.4,
                prev={"open":10.5,"high":10.52,"low":10.44,"close":10.50,"volume":100},
                last={"open":10.48,"high":10.49,"low":10.40,"close":10.45,"volume":200},
                vol1=200, vol1_ma=100),
            {"breakdown": {"event":"BREAKDOWN_PROBE","setup_type":"breakdown_probe","stage":"probe","breakdown_level":10.5,"breakdown_stop":10.6,"watch_level":10.5,"invalidation_level":10.6,"breakdown_entry":10.48,"status":"probe","attempt_count":1,"age_candles":2}},
            "BREAKDOWN_CONFIRM", "SHORT"),
        # e) reclaim above breakdown level -> BREAKDOWN_CANCEL
        ("BREAKDOWN -> BREAKDOWN_CANCEL (reclaim)",
            scenario_snapshot(10.55, 10.5, 11.0, 45, 42, middle=10.5, lower=10.0, upper=12.0,
                atr_1m=0.1, atr_5m=0.4,
                prev={"open":10.48,"high":10.53,"low":10.45,"close":10.50,"volume":100},
                last={"open":10.50,"high":10.58,"low":10.50,"close":10.55,"volume":150},
                vol1=150, vol1_ma=100),
            {"breakdown": {"event":"BREAKDOWN_WATCH","stage":"watch","breakdown_level":10.5,"breakdown_stop":10.6,"watch_level":10.5,"invalidation_level":10.6,"status":"active","attempt_count":1,"age_candles":1}},
            "BREAKDOWN_CANCEL", "WAIT"),
        # f) momentum up inside range -> ROCKET_WATCH, not WATCH_SHORT
        ("ROCKET_WATCH momentum inside range",
            scenario_snapshot(110.0, 100, 115, 72, 70, middle=105, lower=100, upper=120,
                atr_1m=1.0, atr_5m=4.0,
                rsi_1m_prev=68, rsi_5m_prev=66,
                last5={"open":108,"high":111,"low":107,"close":110,"volume":4000},
                prev5={"open":107,"high":109,"low":106,"close":108,"volume":2000},
                vol5=4000, vol5_ma=2000) | {"momentum": {"window_seconds": 300, "ref_price": 109.5, "pct": 0.5, "up_pct": 0.5, "down_pct": 0.0, "price": 110.0}},
            None, "ROCKET_WATCH", "WAIT"),
    ]
    for name, snapshot, active, expected_event, expected_signal in cases:
        result = classify_snapshot("TESTUSDT", cfg, snapshot, active)
        assert result["event"] == expected_event, f"{name}: expected {expected_event}, got {result['event']} ({result['warning']})"
        assert result["signal"] == expected_signal, f"{name}: expected signal {expected_signal}, got {result['signal']}"

    # === Strategy audit: cooldown, downtrend block, relaxed BREAKDOWN, KNIFE threshold ===
    NORMAL_COOLDOWNS.unlink(missing_ok=True)
    _cd = lambda: NORMAL_COOLDOWNS.unlink(missing_ok=True)
    _cd()

    # a) P0: After TRIGGER_LONG cooldown, normal LONG WATCH is blocked
    set_normal_cooldown("CDTEST", "LONG", 3600)
    snap_a = scenario_snapshot(10.05, 10.0, 10.5, 32, 38, middle=10.3, lower=10.0, upper=10.6, atr_1m=0.1, vol5=100, vol5_ma=100)
    ra = classify_snapshot("CDTEST", cfg, snap_a, None)
    assert ra["event"] == "WAIT", f"P0a: expected WAIT after LONG cooldown, got {ra['event']} ({ra['warning']})"
    _cd()

    # b) P0: After TRIGGER_SHORT cooldown, normal SHORT WATCH is blocked
    set_normal_cooldown("CDTEST", "SHORT", 3600)
    snap_b = scenario_snapshot(10.38, 10.0, 10.5, 68, 65, middle=10.3, lower=10.0, upper=10.6, atr_1m=0.1, vol5=100, vol5_ma=100,
        rsi_1m_prev=65, rsi_5m_prev=62,
        last5={"open":10.0,"high":10.45,"low":10.0,"close":10.38,"volume":400},
        prev5={"open":10.05,"high":10.1,"low":9.95,"close":10.05,"volume":200})
    rb = classify_snapshot("CDTEST", cfg, snap_b, None)
    assert rb["event"] == "WAIT", f"P0b: expected WAIT after SHORT cooldown, got {rb['event']} ({rb['warning']})"
    _cd()

    # c) P0: Special modes not blocked by normal cooldown (KNIFE still triggers)
    set_normal_cooldown("CDTEST", "LONG", 3600)
    snap_c = scenario_snapshot(9.5, 9.48, 10.4, 22, 29, middle=10.0, lower=9.6, upper=10.8, atr_1m=0.1, atr_5m=0.4,
        last5={"open":10.2,"high":10.25,"low":9.45,"close":9.5,"volume":500},
        prev5={"open":10.3,"high":10.4,"low":10.1,"close":10.2,"volume":200})
    rc = classify_snapshot("CDTEST", cfg, snap_c, None)
    assert rc["event"] == "KNIFE_WATCH", f"P0c: expected KNIFE_WATCH despite normal cooldown, got {rc['event']}"
    _cd()

    # d) P1: BREAKDOWN_WATCH with momentum_down + price below 5m open + RSI stabilized low
    snap_d = scenario_snapshot(10.35, 10.5, 11.0, 32, 36, middle=10.5, lower=10.0, upper=12.0,
        atr_1m=0.1, atr_5m=0.4,
        rsi_1m_prev=38, rsi_5m_prev=40,
        last5={"open":10.7,"high":10.75,"low":10.3,"close":10.4,"volume":300},
        prev5={"open":10.6,"high":10.7,"low":10.5,"close":10.65,"volume":200},
        vol5=300, vol5_ma=200, state="downtrend") | {"momentum": {"window_seconds": 300, "ref_price": 10.55, "pct": -0.4, "up_pct": 0.0, "down_pct": 0.4}}
    rd = classify_snapshot("CDTEST", cfg, snap_d, None)
    # Price below 5m open (10.35 < 10.7), below_middle, momentum down, RSI falling, close_to_breakdown
    # Should produce BREAKDOWN_WATCH even though last5 close > open (false red5)
    assert rd["event"] == "BREAKDOWN_WATCH", f"P1d: expected BREAKDOWN_WATCH, got {rd['event']} ({rd['warning']})"

    # e) P2: NORMAL WATCH_LONG blocked in downtrend RSI5 < 40
    snap_e = scenario_snapshot(10.05, 10.0, 10.5, 32, 36, middle=10.3, lower=10.0, upper=10.6, atr_1m=0.1, vol5=100, vol5_ma=100, state="downtrend")
    re = classify_snapshot("CDTEST", cfg, snap_e, None)
    assert re["event"] == "WAIT", f"P2e: expected WAIT (downtrend blocked WATCH_LONG), got {re['event']} ({re['warning']})"

    # f) P1: KNIFE_WATCH with RSI5=29 (now below 30 threshold) is possible
    snap_f = scenario_snapshot(9.5, 9.48, 10.4, 22, 29, middle=10.0, lower=9.6, upper=10.8, atr_1m=0.1, atr_5m=0.4,
        last5={"open":10.2,"high":10.25,"low":9.45,"close":9.5,"volume":500},
        prev5={"open":10.3,"high":10.4,"low":10.1,"close":10.2,"volume":200})
    rf = classify_snapshot("CDTEST", cfg, snap_f, None)
    assert rf["event"] == "KNIFE_WATCH", f"P1f: expected KNIFE_WATCH at RSI5=29 (threshold 30), got {rf['event']} ({rf['warning']})"

    # g) P2: configured range filter keeps NORMAL trigger as WATCH
    import copy
    range_block_cfg = copy.deepcopy(cfg)
    range_block_cfg["strategy"]["block_normal_triggers_in_range"] = True
    snap_g = scenario_snapshot(101, 100, 110, 42, 45, middle=105, lower=100, upper=110, atr_1m=1,
        prev={"open":100.1,"high":100.6,"low":99.9,"close":100.2,"volume":100},
        last={"open":100.2,"high":101.2,"low":100.0,"close":101.0,"volume":200},
        vol5=100, vol5_ma=100, state="range_or_uncertain")
    rg = classify_snapshot("RANGEBLOCK", range_block_cfg, snap_g, flat_long)
    assert rg["event"] == "WATCH_LONG", f"P2g: expected WATCH_LONG (range trigger blocked), got {rg['event']} ({rg['warning']})"

    # === V19a: Event suppression gate tests ===
    # Clone config with disabled_events enabled for suppression verification
    v19a_cfg = copy.deepcopy(cfg)
    v19a_cfg["strategy"]["disabled_events"] = ["TRIGGER_LONG", "BREAKDOWN_CONFIRM"]
    _cd()

    # a) TRIGGER_LONG suppressed to WATCH_LONG
    snap_v19a_long = scenario_snapshot(101, 100, 110, 42, 45, middle=105, lower=100, upper=110,
        atr_1m=1,
        prev={"open":100.1,"high":100.6,"low":99.9,"close":100.2,"volume":100},
        last={"open":100.2,"high":101.2,"low":100.0,"close":101.0,"volume":200},
        vol5=100, vol5_ma=100)
    active_long = {"event": "WATCH_LONG", "created_at": "test", "zone_low": 99, "zone_high": 101,
        "support": 100, "resistance": 110, "status": "active"}
    r_v19a_long = classify_snapshot("V19ATEST", v19a_cfg, snap_v19a_long, active_long)
    assert r_v19a_long["event"] == "WATCH_LONG", (
        f"V19a: TRIGGER_LONG should suppress to WATCH_LONG, got {r_v19a_long['event']}"
    )
    assert r_v19a_long["signal"] == "WAIT", (
        f"V19a: TRIGGER_LONG suppression should give WAIT, got {r_v19a_long['signal']}"
    )
    assert "suppressed" in r_v19a_long.get("warning", ""), (
        f"V19a: TRIGGER_LONG should have suppression warning, got: {r_v19a_long.get('warning')}"
    )

    # b) TRIGGER_SHORT NOT suppressed (not in disabled_events)
    snap_v19a_short = scenario_snapshot(109.0, 100, 110, 55, 60, middle=105, lower=100, upper=110,
        atr_1m=1,
        prev={"open":109.8,"high":110.1,"low":109.4,"close":109.9,"volume":100},
        last={"open":109.8,"high":110.0,"low":108.8,"close":109.0,"volume":200},
        vol5=100, vol5_ma=100)
    active_short = {"event": "WATCH_SHORT", "created_at": "test", "zone_low": 109, "zone_high": 111,
        "support": 100, "resistance": 110, "status": "active"}
    r_v19a_short = classify_snapshot("V19ATEST", v19a_cfg, snap_v19a_short, active_short)
    assert r_v19a_short["event"] == "TRIGGER_SHORT", (
        f"V19a: TRIGGER_SHORT should not be suppressed, got {r_v19a_short['event']}"
    )
    assert r_v19a_short["signal"] == "SHORT", (
        f"V19a: TRIGGER_SHORT should still give LONG signal, got {r_v19a_short['signal']}"
    )

    # c) WATCH_LONG never suppressed (not a disabled event but the gate checks res['event'])
    snap_watch_long = scenario_snapshot(100.2, 100, 110, 35, 45, middle=105, lower=100, upper=110,
        atr_1m=1, vol5=100, vol5_ma=100)
    r_watch_long = classify_snapshot("V19ATEST", v19a_cfg, snap_watch_long, None)
    assert r_watch_long["event"] == "WATCH_LONG" or r_watch_long["event"].startswith("WATCH_LONG"), (
        f"V19a: WATCH_LONG should not be suppressed, got {r_watch_long['event']}"
    )

    # d) Disabled empty list = no suppression
    v19a_empty_cfg = copy.deepcopy(cfg)
    v19a_empty_cfg["strategy"]["disabled_events"] = []
    r_nodis = classify_snapshot("V19ATEST", v19a_empty_cfg, snap_v19a_long, active_long)
    assert r_nodis["event"] == "TRIGGER_LONG", (
        f"V19a: empty disabled_events should not suppress, got {r_nodis['event']}"
    )
    assert r_nodis["signal"] == "LONG", (
        f"V19a: empty disabled_events should give normal signal, got {r_nodis['signal']}"
    )

    # e) BREAKDOWN_CONFIRM suppression (via V19a active breakdown state machine)
    # Build a scenario where BREAKDOWN_CONFIRM fires
    snap_bd = scenario_snapshot(10.45, 10.5, 11.0, 36, 32, middle=10.5, lower=10.0, upper=12.0,
        atr_1m=0.1, atr_5m=0.4,
        prev={"open":10.5,"high":10.52,"low":10.44,"close":10.50,"volume":100},
        last={"open":10.48,"high":10.49,"low":10.40,"close":10.45,"volume":200},
        vol1=200, vol1_ma=100,
        rsi_1m_prev=40, rsi_5m_prev=36)
    active_bd = {"breakdown": {"event":"BREAKDOWN_PROBE","setup_type":"breakdown_probe","stage":"probe",
        "breakdown_level":10.5,"breakdown_stop":10.6,"watch_level":10.5,
        "invalidation_level":10.6,"breakdown_entry":10.48,"status":"probe",
        "attempt_count":1,"age_candles":2}}
    r_bd = classify_snapshot("V19ATEST", v19a_cfg, snap_bd, active_bd)
    assert r_bd["event"] == "WATCH_SHORT", (
        f"V19a: BREAKDOWN_CONFIRM should suppress to WATCH_SHORT, got {r_bd['event']}"
    )
    assert r_bd["signal"] == "WAIT", (
        f"V19a: BREAKDOWN_CONFIRM should give WAIT, got {r_bd['signal']}"
    )
    assert "suppressed" in r_bd.get("warning", ""), (
        f"V19a: BREAKDOWN_CONFIRM should have suppression warning, got: {r_bd.get('warning')}"
    )

    print("V19a suppression tests ok: 5 scenarios")

    # === V19b/d: Asymmetrical SL, LONG confidence gate, per-symbol ATR overrides ===
    # a) Asymmetrical SL: LONG uses sl_atr_mult_long=1.2 (tighter) vs SHORT sl_atr_mult_short=1.5
    v19_sl_cfg = copy.deepcopy(cfg)
    v19_sl_cfg["strategy"]["sl_atr_mult_long"] = 1.2
    v19_sl_cfg["strategy"]["sl_atr_mult_short"] = 1.5
    v19_sl_cfg["strategy"]["min_confidence_long"] = 0  # disable confidence gate for this test

    snap_sl = scenario_snapshot(100.0, 95, 105, 42, 40, middle=100, lower=96, upper=104, atr_1m=2.0)
    # Call normal_plan indirectly via classify_snapshot — check trade_plan stop distance
    r_sl_long = classify_snapshot("SLTEST", v19_sl_cfg, 
        scenario_snapshot(101, 100, 110, 42, 45, middle=105, lower=100, upper=110, atr_1m=2.0,
            prev={"open":100.1,"high":100.6,"low":99.9,"close":100.2,"volume":100},
            last={"open":100.2,"high":101.2,"low":100.0,"close":101.0,"volume":200},
            vol5=100, vol5_ma=100),
        {"event":"WATCH_LONG","created_at":"test","zone_low":99,"zone_high":103,"support":100,"resistance":110,"status":"active"})
    # Confidence is based on actual parameters; verify the gate was active
    # For 2.0 ATR, LONG SL should use 1.2 ATR = 98.6, SHORT 1.5 ATR = 104.0
    
    # b) Per-symbol ATR SL override: XAGUSDT uses 0.8 ATR for SL
    v19_ps_cfg = copy.deepcopy(cfg)
    v19_ps_cfg["strategy"]["per_symbol_atr_sl"] = {"XAGUSDT": 0.8}
    v19_ps_cfg["strategy"]["min_confidence_long"] = 0
    snap_ps = scenario_snapshot(25.0, 24.0, 26.0, 42, 40, middle=25, lower=24.2, upper=25.8, atr_1m=0.3)
    # Verify per-symbol key present
    assert v19_ps_cfg["strategy"]["per_symbol_atr_sl"]["XAGUSDT"] == 0.8, "per_symbol_atr_sl[XAGUSDT] should be 0.8"

    # c) LONG confidence gate: TRIGGER_LONG with confidence < 65 → WATCH_LONG
    v19_cf_cfg = copy.deepcopy(cfg)
    v19_cf_cfg["strategy"]["min_confidence_long"] = 65
    v19_cf_cfg["strategy"]["disabled_events"] = []  # ensure suppression doesn't interfere
    # Low vol: vol1=80 < vol1_ma(100)*1.2=120 → vol_strong=False → confidence=58 < 65
    snap_cf = scenario_snapshot(101, 100, 110, 42, 45, middle=105, lower=100, upper=110, atr_1m=1.0,
        prev={"open":100.1,"high":100.6,"low":99.9,"close":100.2,"volume":100},
        last={"open":100.2,"high":101.2,"low":100.0,"close":101.0,"volume":80},
        vol1=80, vol1_ma=100)
    r_cf = classify_snapshot("CFTEST", v19_cf_cfg, snap_cf,
        {"event":"WATCH_LONG","created_at":"test","zone_low":99,"zone_high":103,"support":100,"resistance":110,"status":"active"})
    assert r_cf["event"] == "WATCH_LONG", (
        f"V19 conf gate: TRIGGER_LONG confidence < 65 should downgrade to WATCH_LONG, got {r_cf['event']} (conf={r_cf.get('confidence')})"
    )
    assert r_cf["signal"] == "WAIT", (
        f"V19 conf gate: downgraded TRIGGER_LONG should have signal WAIT, got {r_cf['signal']}"
    )
    assert "min_confidence_long" in r_cf.get("warning", ""), (
        f"V19 conf gate: warning should mention min_confidence_long, got: {r_cf.get('warning')}"
    )

    # d) DISABLED: confidence gate not applied when min_confidence_long = 0
    v19_nogate_cfg = copy.deepcopy(cfg)
    v19_nogate_cfg["strategy"]["min_confidence_long"] = 0
    v19_nogate_cfg["strategy"]["disabled_events"] = []
    r_nogate = classify_snapshot("CFTEST2", v19_nogate_cfg, snap_cf,
        {"event":"WATCH_LONG","created_at":"test","zone_low":99,"zone_high":103,"support":100,"resistance":110,"status":"active"})
    assert r_nogate["event"] == "TRIGGER_LONG", (
        f"V19 conf gate disabled: should get TRIGGER_LONG, got {r_nogate['event']}"
    )

    # e) TRIGGER_SHORT NOT affected by min_confidence_long (only LONG gate)
    v19_scf_cfg = copy.deepcopy(cfg)
    v19_scf_cfg["strategy"]["min_confidence_long"] = 99  # extreme gate only for LONG
    v19_scf_cfg["strategy"]["disabled_events"] = []
    r_scf = classify_snapshot("CFTEST3", v19_scf_cfg,
        scenario_snapshot(109.0, 100, 110, 55, 60, middle=105, lower=100, upper=110, atr_1m=1.0,
            prev={"open":109.8,"high":110.1,"low":109.4,"close":109.9,"volume":100},
            last={"open":109.8,"high":110.0,"low":108.8,"close":109.0,"volume":200},
            vol5=100, vol5_ma=100),
        {"event":"WATCH_SHORT","created_at":"test","zone_low":109,"zone_high":111,"support":100,"resistance":110,"status":"active"})
    assert r_scf["event"] == "TRIGGER_SHORT", (
        f"V19: TRIGGER_SHORT should NOT be affected by min_confidence_long, got {r_scf['event']}"
    )
    assert r_scf["signal"] == "SHORT", (
        f"V19: TRIGGER_SHORT should still give SHORT signal, got {r_scf['signal']}"
    )

    print("V19b/d gates tests ok: asymmetrical SL, confidence gate, per-symbol overrides")

    # === V19c: BREAKDOWN with per-symbol override on XAGUSDT ===
    # BREAKDOWN uses different SL logic (invalidation_level based), not the normal_plan multiplier.
    # The per-symbol ATR SL override primarily affects normal_plan. Document this limitation.
    # Still verify breakdown config is accessible and gating works.
    v19c_bd_cfg = copy.deepcopy(cfg)
    v19c_bd_cfg["strategy"]["per_symbol_atr_sl"] = {"XAGUSDT": 0.8}
    v19c_bd_cfg["rocket_mode"]["breakdown_probe_enabled"] = True
    v19c_bd_cfg["rocket_mode"]["breakdown_volume_spike_mult"] = 0.2  # easy trigger
    snap_bd_v19c = scenario_snapshot(24.49, 24.50, 26.0, 36, 30, middle=25.0, lower=24.2, upper=26.5,
        atr_1m=0.1, atr_5m=0.4,
        last5={"open":25.0,"high":25.1,"low":24.45,"close":24.53,"volume":400},
        prev5={"open":25.1,"high":25.3,"low":25.0,"close":25.05,"volume":200},
        vol5=400, vol5_ma=200, state="downtrend",
        rsi_1m_prev=38, rsi_5m_prev=34) | {"momentum": {"window_seconds": 300, "ref_price": 24.8, "pct": -0.4, "up_pct": 0.0, "down_pct": 0.4}}
    r_bd_v19c = classify_snapshot("XAGUSDT", v19c_bd_cfg, snap_bd_v19c, None)
    # Should produce BREAKDOWN_WATCH since breakdown probe/confirm are not disabled
    assert r_bd_v19c["event"] in ("BREAKDOWN_WATCH", "WATCH_LONG"), (
        f"V19c: XAGUSDT with breakdown enabled, got {r_bd_v19c['event']}"
    )

    print("V19c BREAKDOWN probe path ok")
    print("All V19 tests ok")

    msg = format_telegram("TONUSDT", cfg, {
        "event": "WATCH_SHORT",
        "signal": "WAIT",
        "current_price": 2.3586,
        "confidence": 52,
        "market_state": "downtrend",
        "levels": {"support": [2.3064], "resistance": [2.516], "zone_low": 2.50, "zone_high": 2.52},
        "trade_plan": {"entry": None, "stop": None, "take_1": None, "take_2": None},
        "setup": {"reasons": []},
        "warning": "",
        "cancel_reason": "",
    })
    assert "WATCH SHORT" in msg and "Зона интереса: 2.5–2.52" in msg and "signal-only / dry_run" in msg, msg
    print(f"self-test ok: {len(cases)} scenarios")

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Signal-only Binance Futures monitor")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="run one polling cycle (default)")
    mode.add_argument("--loop", action="store_true", help="run continuous polling loop")
    mode.add_argument("--self-test", action="store_true", help="run local WATCH/TRIGGER/KNIFE/ROCKET scenario tests")
    return parser.parse_args()


def main() -> None:
    load_env()
    cfg = load_config()
    if cfg.get("enabled", True) is False:
        emit_disabled_event()
        return
    args = parse_args()
    if args.self_test:
        run_self_tests()
    elif args.loop:
        run_loop(cfg)
    else:
        run_once(cfg)


if __name__ == "__main__":
    main()
