#!/usr/bin/env python3
"""Realistic public-data backtest and outcome tracker for trading-signal.

Safety invariants:
- public Binance Futures klines only;
- no private or signed endpoints;
- no .env loading;
- strategy behavior remains owned by run_signal.py / strategy_modes.py.
"""

from __future__ import annotations

import argparse
import bisect
import csv
import hashlib
import json
import math
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import requests

ROOT = Path(__file__).parent.resolve()
sys.path.insert(0, str(ROOT))

STATE = ROOT / "state_backtest"
STATE.mkdir(exist_ok=True)
CACHE = ROOT / "cache" / "klines"
CACHE.mkdir(parents=True, exist_ok=True)

import run_signal as rs  # noqa: E402

rs.STATE = STATE
rs.ACTIVE_SETUPS_PATH = STATE / "active_setups.json"
rs.LAST_ALERTS_PATH = STATE / "last_alerts.json"
rs.NORMAL_COOLDOWNS = STATE / "normal_cooldowns.json"
rs.RISK_STOP_PATH = STATE / "risk_stop.json"

_BT_NORMAL_COOLDOWNS: Dict[str, Any] = {}
_BT_ACTIVE_CFG: Dict[str, Any] = {}


def _bt_load_normal_cooldowns() -> Dict[str, Any]:
    return _BT_NORMAL_COOLDOWNS


def _bt_save_normal_cooldowns(data: Dict[str, Any]) -> None:
    _BT_NORMAL_COOLDOWNS.clear()
    _BT_NORMAL_COOLDOWNS.update(data)


rs.load_normal_cooldowns = _bt_load_normal_cooldowns
rs.save_normal_cooldowns = _bt_save_normal_cooldowns
rs.load_config = lambda path="config.json": _BT_ACTIVE_CFG
rs.strategy_modes._knife_consecutive_losses = lambda symbol="": 0

# strategy_modes is imported by run_signal during module initialization. In that
# circular import path its optional helpers may be absent; populate them from the
# fully initialized run_signal module for deterministic backtest imports.
for _helper in (
    "active_bucket",
    "attempts_for",
    "build_trade_plan",
    "candle_range",
    "lower_wick_ratio",
    "rr_long",
    "rr_short",
    "round_price",
    "safe_float",
    "set_event",
):
    if hasattr(rs, _helper):
        setattr(rs.strategy_modes, _helper, getattr(rs, _helper))

BASE_URL = "https://fapi.binance.com"
CONFIG_PATH = ROOT / "config.json"
ACTIONABLE_EVENTS = {
    "TRIGGER_LONG",
    "TRIGGER_SHORT",
    "KNIFE_PROBE",
    "KNIFE_CONFIRM",
    "ROCKET_PROBE",
    "ROCKET_CONFIRM",
    "BREAKDOWN_PROBE",
    "BREAKDOWN_CONFIRM",
}

TRADE_COLUMNS = [
    "run_id",
    "signal_id",
    "symbol",
    "delay_sec",
    "leverage",
    "signal_ts",
    "entry_ts",
    "exit_ts",
    "event",
    "signal",
    "side",
    "confidence",
    "setup_type",
    "market_state",
    "trigger_reason",
    "rsi_1m",
    "rsi_5m",
    "rsi_mid_1m",
    "rsi_mid_5m",
    "rsi_15m",
    "rsi_mid_15m",
    "market_state_15m",
    "atr_1m",
    "atr_5m",
    "atr_15m",
    "atr_pct_1m",
    "ema_fast_1m",
    "ema_slow_1m",
    "ema_fast_5m",
    "ema_slow_5m",
    "vwap_1m",
    "vwap_5m",
    "taker_buy_ratio_1m",
    "taker_buy_ratio_5m",
    "spread_bps",
    "book_imbalance",
    "risk_distance_pct",
    "net_rr",
    "entry_price_raw",
    "entry_price_slipped",
    "stop_price",
    "take_1",
    "take_2",
    "exit_price",
    "exit_reason",
    "sl_hit",
    "tp1_hit",
    "tp2_hit",
    "timeout_hit",
    "bars_held",
    "notional",
    "margin",
    "entry_fee",
    "exit_fee",
    "gross_pnl",
    "net_pnl",
    "return_on_margin_pct",
    "balance_after",
    "mfe_abs",
    "mae_abs",
    "mfe_pct",
    "mae_pct",
    "price_after_5m",
    "price_after_15m",
    "price_after_30m",
    "price_after_60m",
]

OUTCOME_COLUMNS = [
    "run_id",
    "signal_id",
    "symbol",
    "signal_ts",
    "event",
    "signal",
    "side",
    "confidence",
    "setup_type",
    "market_state",
    "trigger_reason",
    "rsi_1m",
    "rsi_5m",
    "rsi_mid_1m",
    "rsi_mid_5m",
    "rsi_15m",
    "rsi_mid_15m",
    "market_state_15m",
    "atr_1m",
    "atr_5m",
    "atr_15m",
    "atr_pct_1m",
    "ema_fast_1m",
    "ema_slow_1m",
    "ema_fast_5m",
    "ema_slow_5m",
    "vwap_1m",
    "vwap_5m",
    "taker_buy_ratio_1m",
    "taker_buy_ratio_5m",
    "spread_bps",
    "book_imbalance",
    "risk_distance_pct",
    "net_rr",
    "entry_price_raw",
    "stop_price",
    "take_1",
    "take_2",
    "exit_ts",
    "exit_price",
    "exit_reason",
    "sl_hit",
    "tp1_hit",
    "tp2_hit",
    "timeout_hit",
    "bars_held",
    "mfe_abs",
    "mae_abs",
    "mfe_pct",
    "mae_pct",
    "price_after_5m",
    "price_after_15m",
    "price_after_30m",
    "price_after_60m",
]


def load_config() -> Dict[str, Any]:
    cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    if cfg.get("mode") != "dry_run" or cfg.get("risk", {}).get("allow_live_orders") is not False:
        raise RuntimeError("Safety stop: config must be mode=dry_run and risk.allow_live_orders=false")
    cfg.setdefault("risk", {})["max_leverage"] = min(int(cfg.get("risk", {}).get("max_leverage", 3)), 3)
    return cfg


def utc_ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def iso_ms(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat(timespec="seconds")


def parse_candles(rows: List[List[Any]]) -> List[Dict[str, float]]:
    candles: List[Dict[str, float]] = []
    for row in rows:
        candles.append(
            {
                "open_time": int(row[0]),
                "open": float(row[1]),
                "high": float(row[2]),
                "low": float(row[3]),
                "close": float(row[4]),
                "volume": float(row[5]),
                "close_time": int(row[6]),
                "taker_buy_volume": float(row[9]) if len(row) > 9 else None,
                "taker_buy_quote_volume": float(row[10]) if len(row) > 10 else None,
            }
        )
    return candles


def cache_path(symbol: str, interval: str, start_ms: int, end_ms: int) -> Path:
    return CACHE / f"{symbol.upper()}_{interval}_{start_ms}_{end_ms}.json"


def interval_ms(interval: str) -> int:
    table = {
        "1m": 60_000,
        "3m": 180_000,
        "5m": 300_000,
        "15m": 900_000,
        "30m": 1_800_000,
        "1h": 3_600_000,
    }
    return table.get(interval, 300_000)


def fetch_klines(symbol: str, interval: str, start_ms: int, end_ms: int) -> List[Dict[str, float]]:
    """Fetch public Binance Futures klines in deterministic pages."""
    path = cache_path(symbol, interval, start_ms, end_ms)
    if path.exists():
        cached = json.loads(path.read_text(encoding="utf-8"))
        if cached and "taker_buy_volume" in cached[-1]:
            return cached
        print(f"    {symbol} {interval}: cache lacks taker flow, refreshing")

    all_rows: List[List[Any]] = []
    cursor = start_ms
    step_ms = interval_ms(interval)
    while cursor < end_ms:
        params = {
            "symbol": symbol,
            "interval": interval,
            "startTime": cursor,
            "endTime": end_ms,
            "limit": 1500,
        }
        response = requests.get(f"{BASE_URL}/fapi/v1/klines", params=params, timeout=20)
        response.raise_for_status()
        rows = response.json()
        if not rows:
            break
        all_rows.extend(rows)
        last_open = int(rows[-1][0])
        next_cursor = last_open + step_ms
        if next_cursor <= cursor:
            break
        cursor = next_cursor
        time.sleep(0.04)
    parsed = parse_candles(all_rows)
    dedup = {int(c["open_time"]): c for c in parsed}
    candles = [dedup[k] for k in sorted(dedup)]
    path.write_text(json.dumps(candles, separators=(",", ":")) + "\n", encoding="utf-8")
    return candles


def fetch_klines_cached(symbol: str, interval: str, start_ms: int, end_ms: int) -> List[Dict[str, float]]:
    path = cache_path(symbol, interval, start_ms, end_ms)
    source = "cache" if path.exists() else "network"
    print(f"    {symbol} {interval}: {source}")
    return fetch_klines(symbol, interval, start_ms, end_ms)


def price_at(candles: List[Dict[str, float]], open_times: List[int], ts_ms: int) -> Optional[float]:
    idx = bisect.bisect_right(open_times, ts_ms) - 1
    if idx < 0 or idx >= len(candles):
        return None
    c = candles[idx]
    if ts_ms > int(c["close_time"]):
        if idx + 1 < len(candles):
            return float(candles[idx + 1]["open"])
        return float(c["close"])
    span = max(1, int(c["close_time"]) - int(c["open_time"]))
    pos = min(1.0, max(0.0, (ts_ms - int(c["open_time"])) / span))
    return float(c["open"]) + (float(c["close"]) - float(c["open"])) * pos


def first_present(*values: Any) -> Optional[float]:
    for value in values:
        if value is None or value == "":
            continue
        try:
            return float(value)
        except (TypeError, ValueError):
            continue
    return None


def trade_levels(result: Dict[str, Any], current_price: float) -> Tuple[Optional[float], Optional[float], Optional[float]]:
    plan = result.get("trade_plan") or {}
    entry = first_present(
        plan.get("entry"),
        result.get("probe_entry"),
        result.get("rocket_entry"),
        result.get("breakdown_entry"),
        current_price,
    )
    stop = first_present(
        plan.get("stop"),
        result.get("probe_stop"),
        result.get("rocket_stop"),
        result.get("breakdown_stop"),
    )
    take_1 = first_present(
        plan.get("take_1"),
        result.get("bounce_target_1"),
        result.get("rocket_target_1"),
        result.get("breakdown_target_1"),
    )
    take_2 = first_present(
        plan.get("take_2"),
        result.get("bounce_target_2"),
        result.get("rocket_target_2"),
        result.get("breakdown_target_2"),
    )
    if take_2 is None:
        take_2 = take_1
    return entry, stop, take_1, take_2


def entry_is_valid(side: str, entry: float, stop: float, take_1: Optional[float]) -> bool:
    """Reject delayed entries that are already invalidated or past TP1."""
    side = side.upper()
    if side == "LONG":
        return entry > stop and (take_1 is None or entry < take_1)
    return entry < stop and (take_1 is None or entry > take_1)


def signal_side(result: Dict[str, Any]) -> str:
    event = str(result.get("event", ""))
    signal = str(result.get("signal", ""))
    if "SHORT" in event or "SHORT" in signal or event.startswith("BREAKDOWN"):
        return "SHORT"
    return "LONG"


def make_signal_id(result: Dict[str, Any]) -> str:
    raw = "|".join(
        str(result.get(key, ""))
        for key in ("timestamp", "symbol", "event", "signal")
    )
    raw = f"{raw}|{result.get('current_price', '')}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


def scan_trade_outcome(
    candles: List[Dict[str, float]],
    open_times: List[int],
    signal_idx: int,
    signal_ts_ms: int,
    side: str,
    raw_entry: float,
    slipped_entry: float,
    stop: float,
    take_1: Optional[float],
    take_2: Optional[float],
    delay_sec: int,
    timeout_minutes: int,
    horizons: Iterable[int],
    traversal_order: str = "adverse_first",
) -> Dict[str, Any]:
    entry_ts_ms = signal_ts_ms + delay_sec * 1000
    timeout_ms = entry_ts_ms + timeout_minutes * 60_000
    start_idx = max(0, bisect.bisect_right(open_times, entry_ts_ms) - 1)
    end_idx = min(len(candles) - 1, bisect.bisect_right(open_times, timeout_ms))

    sl_hit = tp1_hit = tp2_hit = timeout_hit = False
    exit_reason = "timeout"
    exit_price = float(candles[end_idx]["close"])
    exit_idx = end_idx

    mfe_abs = 0.0
    mae_abs = 0.0
    for idx in range(start_idx, end_idx + 1):
        c = candles[idx]
        hi, lo = float(c["high"]), float(c["low"])
        if side == "LONG":
            favorable = hi - slipped_entry
            adverse = slipped_entry - lo
            mfe_abs = max(mfe_abs, favorable)
            mae_abs = max(mae_abs, adverse)
            if traversal_order == "favorable_first":
                # V18: check TP first (favorable), then SL
                if take_2 is not None and hi >= take_2:
                    tp1_hit = take_1 is not None and hi >= take_1
                    tp2_hit = True
                    exit_reason = "TP2"
                    exit_price = take_2
                    exit_idx = idx
                    break
                if take_1 is not None and hi >= take_1:
                    tp1_hit = True
                    exit_reason = "TP1"
                    exit_price = take_1
                    exit_idx = idx
                    break
                if lo <= stop:
                    sl_hit = True
                    exit_reason = "SL"
                    exit_price = stop
                    exit_idx = idx
                    break
            else:
                # Conservative same-candle traversal: adverse stop first.
                if lo <= stop:
                    sl_hit = True
                    exit_reason = "SL"
                    exit_price = stop
                    exit_idx = idx
                    break
                if take_2 is not None and hi >= take_2:
                    tp1_hit = take_1 is not None and hi >= take_1
                    tp2_hit = True
                    exit_reason = "TP2"
                    exit_price = take_2
                    exit_idx = idx
                    break
                if take_1 is not None and hi >= take_1:
                    tp1_hit = True
                    exit_reason = "TP1"
                    exit_price = take_1
                    exit_idx = idx
                    break
        else:
            favorable = slipped_entry - lo
            adverse = hi - slipped_entry
            mfe_abs = max(mfe_abs, favorable)
            mae_abs = max(mae_abs, adverse)
            if traversal_order == "favorable_first":
                # V18: check TP first (favorable), then SL
                if take_2 is not None and lo <= take_2:
                    tp1_hit = take_1 is not None and lo <= take_1
                    tp2_hit = True
                    exit_reason = "TP2"
                    exit_price = take_2
                    exit_idx = idx
                    break
                if take_1 is not None and lo <= take_1:
                    tp1_hit = True
                    exit_reason = "TP1"
                    exit_price = take_1
                    exit_idx = idx
                    break
                if hi >= stop:
                    sl_hit = True
                    exit_reason = "SL"
                    exit_price = stop
                    exit_idx = idx
                    break
            else:
                if hi >= stop:
                    sl_hit = True
                    exit_reason = "SL"
                    exit_price = stop
                    exit_idx = idx
                    break
                if take_2 is not None and lo <= take_2:
                    tp1_hit = take_1 is not None and lo <= take_1
                    tp2_hit = True
                    exit_reason = "TP2"
                    exit_price = take_2
                    exit_idx = idx
                    break
                if take_1 is not None and lo <= take_1:
                    tp1_hit = True
                    exit_reason = "TP1"
                    exit_price = take_1
                    exit_idx = idx
                    break
    else:
        timeout_hit = True

    if exit_reason == "timeout":
        timeout_hit = True

    prices_after: Dict[str, Optional[float]] = {}
    for minutes in horizons:
        prices_after[f"price_after_{minutes}m"] = price_at(candles, open_times, signal_ts_ms + int(minutes) * 60_000)

    mfe_pct = (mfe_abs / slipped_entry * 100.0) if slipped_entry else 0.0
    mae_pct = (mae_abs / slipped_entry * 100.0) if slipped_entry else 0.0
    return {
        "entry_ts_ms": entry_ts_ms,
        "exit_ts_ms": int(candles[exit_idx]["close_time"]),
        "exit_price": exit_price,
        "exit_reason": exit_reason,
        "sl_hit": sl_hit,
        "tp1_hit": tp1_hit,
        "tp2_hit": tp2_hit,
        "timeout_hit": timeout_hit,
        "bars_held": max(1, exit_idx - start_idx + 1),
        "mfe_abs": mfe_abs,
        "mae_abs": mae_abs,
        "mfe_pct": mfe_pct,
        "mae_pct": mae_pct,
        **prices_after,
    }


def pnl_for(side: str, entry: float, exit_price: float, notional: float) -> float:
    if side == "LONG":
        return notional * ((exit_price - entry) / entry)
    return notional * ((entry - exit_price) / entry)


class BacktestEngine:
    def __init__(
        self,
        cfg: Dict[str, Any],
        symbol_data: Dict[str, Dict[str, List[Dict[str, float]]]],
        delays: List[int],
        leverages: List[int],
        traversal_order: str = "adverse_first",
        step: int = 1,
    ) -> None:
        self.cfg = cfg
        _BT_ACTIVE_CFG.clear()
        _BT_ACTIVE_CFG.update(cfg)
        self.bt = cfg["backtest"]
        self.symbol_data = symbol_data
        self.delays = delays
        self.leverages = leverages
        self.traversal_order = traversal_order
        self.step = max(1, int(step))
        self.balance = float(self.bt["initial_balance"])
        self.active_setups: Dict[str, Any] = {}
        self.trades: List[Dict[str, Any]] = []
        self.outcomes: List[Dict[str, Any]] = []
        self.signals_seen: set[str] = set()
        self.context_cache: Dict[str, Dict[int, Dict[str, Any]]] = {}
        self.run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self._clear_state()

    def _clear_state(self) -> None:
        _BT_NORMAL_COOLDOWNS.clear()
        for path in (rs.ACTIVE_SETUPS_PATH, rs.LAST_ALERTS_PATH, rs.NORMAL_COOLDOWNS, rs.RISK_STOP_PATH):
            Path(path).write_text("{}\n")

    def _window_1m(self, candles: List[Dict[str, float]], idx: int, limit: int) -> List[Dict[str, float]]:
        start = max(0, idx - limit + 1)
        return candles[start : idx + 1]

    def _window_5m(self, candles: List[Dict[str, float]], close_times: List[int], ts_ms: int) -> List[Dict[str, float]]:
        upto = bisect.bisect_right(close_times, ts_ms)
        return candles[:upto]

    def _ensure_context_cache(self, symbol: str, candles_5m: List[Dict[str, float]]) -> Dict[int, Dict[str, Any]]:
        cached = self.context_cache.get(symbol)
        if cached is not None:
            return cached
        strategy = self.cfg["strategy"]
        closes = [float(c["close"]) for c in candles_5m]
        highs = [float(c["high"]) for c in candles_5m]
        lows = [float(c["low"]) for c in candles_5m]
        volumes = [float(c["volume"]) for c in candles_5m]
        taker_volumes = [rs.safe_float(c.get("taker_buy_volume")) for c in candles_5m]
        rsi_fast = self._rsi_series(closes, int(strategy["rsi_fast"]))
        rsi_mid = self._rsi_series(closes, int(strategy["rsi_mid"]))
        bb_period = int(strategy["bollinger_period"])
        bb_mult = float(strategy["bollinger_std"])
        atr_period = int(strategy["atr_period"])
        vol_period = int(strategy["volume_ma_period"])
        ema_fast_period = int(strategy.get("ema_fast_period", 9))
        ema_slow_period = int(strategy.get("ema_slow_period", 21))
        vwap_period = int(strategy.get("vwap_period", 96))
        taker_period = int(strategy.get("taker_ratio_period", 20))
        by_close: Dict[int, Dict[str, Any]] = {}
        for idx, candle in enumerate(candles_5m):
            close_slice = closes[: idx + 1]
            bb = None
            if idx + 1 >= bb_period:
                subset = close_slice[-bb_period:]
                mean = sum(subset) / bb_period
                sd = math.sqrt(sum((x - mean) ** 2 for x in subset) / bb_period)
                bb = {"upper": mean + bb_mult * sd, "middle": mean, "lower": mean - bb_mult * sd}
            atr_val = None
            if idx + 1 > atr_period:
                trs = []
                start = idx + 1 - atr_period
                for j in range(start, idx + 1):
                    prev_close = closes[j - 1]
                    trs.append(max(highs[j] - lows[j], abs(highs[j] - prev_close), abs(lows[j] - prev_close)))
                atr_val = sum(trs) / atr_period
            volume_ma = sum(volumes[idx + 1 - vol_period : idx + 1]) / vol_period if idx + 1 >= vol_period else None
            ema_fast = rs.ema(close_slice, ema_fast_period)
            ema_slow = rs.ema(close_slice, ema_slow_period)
            vwap = None
            if idx + 1 >= 1:
                start_vwap = max(0, idx + 1 - vwap_period)
                vol_sum = sum(volumes[start_vwap : idx + 1])
                if vol_sum > 0:
                    vwap = sum(closes[j] * volumes[j] for j in range(start_vwap, idx + 1)) / vol_sum
            taker_ratio = None
            if idx + 1 >= taker_period:
                start_taker = idx + 1 - taker_period
                vol_sum = sum(volumes[start_taker : idx + 1])
                taker_sum = sum(taker_volumes[start_taker : idx + 1])
                if vol_sum > 0:
                    taker_ratio = max(0.0, min(1.0, taker_sum / vol_sum))
            local_lows = lows[max(0, idx - 19) : idx + 1]
            local_highs = highs[max(0, idx - 19) : idx + 1]
            by_close[int(candle["close_time"])] = {
                "idx": idx,
                "rsi_fast": rsi_fast[idx],
                "rsi_fast_prev": rsi_fast[idx - 1] if idx > 0 else rsi_fast[idx],
                "rsi_mid": rsi_mid[idx],
                "bollinger": bb,
                "atr": atr_val,
                "atr_pct": (atr_val / closes[idx] * 100.0) if atr_val is not None and closes[idx] > 0 else None,
                "ema_fast": ema_fast,
                "ema_slow": ema_slow,
                "vwap": vwap,
                "taker_buy_ratio": taker_ratio,
                "volume_ma": volume_ma,
                "support": min(local_lows),
                "resistance": max(local_highs),
                "last_volume": volumes[idx],
                "last": candle,
                "prev": candles_5m[idx - 1] if idx > 0 else candle,
                "close": closes[idx],
                "prev_mid": (sum(closes[idx + 1 - 25 : idx + 1 - 5]) / 20) if idx + 1 >= 25 else None,
                "len": idx + 1,
                "local_low_20": min(local_lows),
                "local_high_20": max(local_highs),
            }
        self.context_cache[symbol] = by_close
        return by_close

    @staticmethod
    def _rsi_series(closes: List[float], period: int) -> List[Optional[float]]:
        values: List[Optional[float]] = [None] * len(closes)
        if period <= 0 or len(closes) <= period:
            return values
        gains = []
        losses = []
        for i in range(1, period + 1):
            delta = closes[i] - closes[i - 1]
            gains.append(max(delta, 0.0))
            losses.append(max(-delta, 0.0))
        avg_gain = sum(gains) / period
        avg_loss = sum(losses) / period
        values[period] = 100.0 if avg_loss == 0 else 100 - (100 / (1 + avg_gain / avg_loss))
        for i in range(period + 1, len(closes)):
            delta = closes[i] - closes[i - 1]
            gain = max(delta, 0.0)
            loss = max(-delta, 0.0)
            avg_gain = (avg_gain * (period - 1) + gain) / period
            avg_loss = (avg_loss * (period - 1) + loss) / period
            values[i] = 100.0 if avg_loss == 0 else 100 - (100 / (1 + avg_gain / avg_loss))
        return values

    def run(self) -> None:
        strategy = self.cfg["strategy"]
        limit_1m = max(120, int(strategy["bollinger_period"]) + 10)
        warmup = max(limit_1m, int(strategy["bollinger_period"]) * 5 + 5)
        symbols = list(self.symbol_data)
        for symbol in symbols:
            data = self.symbol_data[symbol]
            candles_1m = data["1m"]
            candles_5m = data["5m"]
            candles_15m = data.get("15m", [])
            close_5m = [int(c["close_time"]) for c in candles_5m]
            close_15m = [int(c["close_time"]) for c in candles_15m]
            print(f"[*] {symbol}: simulating {len(candles_1m)} one-minute candles (step={self.step})")
            for idx in range(warmup, len(candles_1m), self.step):
                if self.balance <= 0.0:
                    print(f"[!] Balance depleted ({self.balance:.2f}). Stopping simulation.")
                    break
                self._simulate_tick(symbol, idx, candles_1m, candles_5m, close_5m, limit_1m, candles_15m, close_15m)
            if self.balance <= 0.0:
                break

    def _simulate_tick(
        self,
        symbol: str,
        idx: int,
        candles_1m: List[Dict[str, float]],
        candles_5m: List[Dict[str, float]],
        close_5m: List[int],
        limit_1m: int,
        candles_15m: Optional[List[Dict[str, float]]] = None,
        close_15m: Optional[List[int]] = None,
    ) -> None:
        candle = candles_1m[idx]
        ts_ms = int(candle["close_time"])
        context_candles = self._window_5m(candles_5m, close_5m, ts_ms)
        if len(context_candles) < int(self.cfg["strategy"]["bollinger_period"]) + 2:
            return
        context = self._ensure_context_cache(symbol, candles_5m)[int(context_candles[-1]["close_time"])]
        higher_context = None
        if candles_15m and close_15m:
            higher_candles = self._window_5m(candles_15m, close_15m, ts_ms)
            if len(higher_candles) >= int(self.cfg["strategy"]["bollinger_period"]) + 2:
                higher_context = self._ensure_context_cache(f"{symbol}:15m", candles_15m)[int(higher_candles[-1]["close_time"])]
        trigger_candles = self._window_1m(candles_1m, idx, limit_1m)
        price = float(candle["close"])
        day_ref = candles_1m[max(0, idx - 1440)]["close"]
        change_24h = ((price / float(day_ref)) - 1.0) * 100.0 if day_ref else 0.0
        market = {
            "context_candles": context_candles,
            "trigger_candles": trigger_candles,
            "ticker": {"priceChangePercent": change_24h},
            "mark": {"markPrice": price, "lastFundingRate": 0.0},
            "funding_rate": 0.0,
            "timestamp": iso_ms(ts_ms),
        }
        try:
            result = self._classify_fast(symbol, market, context, higher_context)
        except Exception as exc:
            print(f"[!] classify failed {symbol} {iso_ms(ts_ms)}: {exc}")
            return

        result["timestamp"] = iso_ms(ts_ms)
        result["current_price"] = rs.round_price(price)
        result["signal_id"] = make_signal_id(result)
        event = result.get("event")
        if event in ACTIONABLE_EVENTS and result["signal_id"] not in self.signals_seen:
            self.signals_seen.add(result["signal_id"])
            self._record_signal(symbol, idx, result)
        self.active_setups = rs.update_active_setups(result, self.active_setups)

    def _classify_fast(self, symbol: str, data: Dict[str, Any], context: Dict[str, Any], higher_context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        strategy = self.cfg["strategy"]
        trigger = rs.compute_indicators(data["trigger_candles"], strategy)
        price = float(data["trigger_candles"][-1]["close"])
        mark_price = float(data["mark"].get("markPrice", price))
        change_24h = float(data["ticker"].get("priceChangePercent", 0))
        state = self._market_state_fast(context, change_24h)
        higher_state = self._market_state_fast(higher_context, change_24h) if higher_context else "unknown"
        bb5 = context["bollinger"]
        bb1 = trigger["bollinger"]
        atr1 = trigger["atr"] or max(price * 0.001, 0.000001)
        atr5 = context["atr"] or atr1 * 5
        vol_strong = trigger["volume_ma"] is not None and trigger["last_volume"] > trigger["volume_ma"] * float(strategy.get("volume_spike_multiplier", 1.2))
        momentum_seconds = int(float(self.cfg.get("rocket_mode", {}).get("momentum_lookback_seconds", 300)))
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
        support_candidates = [context["support"]]
        resistance_candidates = [context["resistance"]]
        if context.get("bollinger"):
            support_candidates.append(context["bollinger"].get("lower", context["support"]))
            resistance_candidates.extend([context["bollinger"].get("middle", context["resistance"]), context["bollinger"].get("upper", context["resistance"])])
        support = min(rs.safe_float(x, price) for x in support_candidates if x is not None)
        resistance = max(rs.safe_float(x, price) for x in resistance_candidates if x is not None)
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
            "rsi_1m_prev": rs.rsi(trigger["closes"][:-1], int(strategy["rsi_fast"])) if len(trigger["closes"]) > int(strategy["rsi_fast"]) + 1 else rsi1,
            "rsi_5m_prev": context["rsi_fast_prev"],
            "support": support,
            "resistance": resistance,
            "local_low": context["local_low_20"],
            "local_high": context["local_high_20"],
            "local_low_20": context["local_low_20"],
            "local_high_20": context["local_high_20"],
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
            "timestamp": data.get("timestamp"),
            "indicators": {
                "rsi_1m": round(rsi1, 2) if rsi1 is not None else None,
                "rsi_5m": round(rsi5, 2) if rsi5 is not None else None,
                "rsi_mid_1m": round(trigger["rsi_mid"], 2) if trigger["rsi_mid"] is not None else None,
                "rsi_mid_5m": round(context["rsi_mid"], 2) if context["rsi_mid"] is not None else None,
                "bollinger_1m": {k: rs.round_price(v) for k, v in (bb1 or {}).items()},
                "bollinger_5m": {k: rs.round_price(v) for k, v in (bb5 or {}).items()},
                "atr_1m": rs.round_price(trigger["atr"]),
                "atr_5m": rs.round_price(context["atr"]),
                "atr_pct_1m": round(trigger["atr_pct"], 5) if trigger.get("atr_pct") is not None else None,
                "atr_pct_5m": round(context["atr_pct"], 5) if context.get("atr_pct") is not None else None,
                "ema_fast_1m": rs.round_price(trigger.get("ema_fast")),
                "ema_slow_1m": rs.round_price(trigger.get("ema_slow")),
                "ema_fast_5m": rs.round_price(context.get("ema_fast")),
                "ema_slow_5m": rs.round_price(context.get("ema_slow")),
                "vwap_1m": rs.round_price(trigger.get("vwap")),
                "vwap_5m": rs.round_price(context.get("vwap")),
                "taker_buy_ratio_1m": round(trigger["taker_buy_ratio"], 4) if trigger.get("taker_buy_ratio") is not None else None,
                "taker_buy_ratio_5m": round(context["taker_buy_ratio"], 4) if context.get("taker_buy_ratio") is not None else None,
                "volume_ma_1m": round(trigger["volume_ma"], 2) if trigger["volume_ma"] is not None else None,
                "volume_ma_5m": round(context["volume_ma"], 2) if context["volume_ma"] is not None else None,
                "rsi_15m": round(higher_context["rsi_fast"], 2) if higher_context and higher_context["rsi_fast"] is not None else None,
                "rsi_mid_15m": round(higher_context["rsi_mid"], 2) if higher_context and higher_context["rsi_mid"] is not None else None,
                "bollinger_15m": {k: rs.round_price(v) for k, v in ((higher_context or {}).get("bollinger") or {}).items()},
                "atr_15m": rs.round_price((higher_context or {}).get("atr")),
                "atr_pct_15m": round(higher_context["atr_pct"], 5) if higher_context and higher_context.get("atr_pct") is not None else None,
                "ema_fast_15m": rs.round_price((higher_context or {}).get("ema_fast")),
                "ema_slow_15m": rs.round_price((higher_context or {}).get("ema_slow")),
                "vwap_15m": rs.round_price((higher_context or {}).get("vwap")),
                "taker_buy_ratio_15m": round(higher_context["taker_buy_ratio"], 4) if higher_context and higher_context.get("taker_buy_ratio") is not None else None,
                "market_state_15m": higher_state,
                "spread_bps": 0.0,
                "book_imbalance": None,
            },
        }
        return rs.classify_snapshot(symbol, self.cfg, snapshot, self.active_setups.get(symbol))

    @staticmethod
    def _market_state_fast(context: Dict[str, Any], change_24h: float) -> str:
        bb = context["bollinger"]
        if not bb or context["len"] < 25:
            return "range_or_uncertain"
        price = context["close"]
        prev_mid = context["prev_mid"] or bb["middle"]
        slope = bb["middle"] - prev_mid
        if price > bb["middle"] and slope > 0 and change_24h >= 0:
            return "uptrend"
        if price < bb["middle"] and slope < 0 and change_24h <= 0:
            return "downtrend"
        return "range_or_uncertain"

    def _record_signal(self, symbol: str, idx: int, result: Dict[str, Any]) -> None:
        candles = self.symbol_data[symbol]["1m"]
        open_times = [int(c["open_time"]) for c in candles]
        signal_ts_ms = int(candles[idx]["close_time"])
        side = signal_side(result)
        current_price = float(candles[idx]["close"])
        plan_entry, stop, take_1, take_2 = trade_levels(result, current_price)
        if plan_entry is None or stop is None:
            return
        if not entry_is_valid(side, current_price, float(stop), take_1):
            return

        base_delay = int(self.bt.get("entry_delay_seconds", [0])[0])
        base_raw = price_at(candles, open_times, signal_ts_ms + base_delay * 1000) or current_price
        base = scan_trade_outcome(
            candles,
            open_times,
            idx,
            signal_ts_ms,
            side,
            base_raw,
            base_raw,
            float(stop),
            take_1,
            take_2,
            base_delay,
            int(self.bt["timeout_minutes"]),
            self.bt["outcome_horizons_minutes"],
            traversal_order=self.traversal_order,
        )
        self.outcomes.append(self._outcome_row(result, side, base_raw, stop, take_1, take_2, base))

        for delay in self.delays:
            raw_entry = price_at(candles, open_times, signal_ts_ms + delay * 1000)
            if raw_entry is None:
                continue
            slipped_entry = raw_entry * (1.0 + self._slippage_sign(side))
            for lev in self.leverages:
                self._simulate_trade(result, side, raw_entry, slipped_entry, float(stop), take_1, take_2, idx, signal_ts_ms, delay, lev)

    def _slippage_sign(self, side: str) -> float:
        slip = float(self.bt["slippage_bps"]) / 10_000.0
        return slip if side == "LONG" else -slip

    def _simulate_trade(
        self,
        result: Dict[str, Any],
        side: str,
        raw_entry: float,
        slipped_entry: float,
        stop: float,
        take_1: Optional[float],
        take_2: Optional[float],
        idx: int,
        signal_ts_ms: int,
        delay: int,
        leverage: int,
    ) -> None:
        if self.balance < float(self.bt["min_trade_size"]):
            return
        if not entry_is_valid(side, slipped_entry, stop, take_1):
            return
        margin = min(float(self.bt["min_trade_size"]), self.balance)
        notional = margin * leverage
        fee_rate = float(self.bt["fee_rate"])
        candles = self.symbol_data[result["symbol"]]["1m"]
        open_times = [int(c["open_time"]) for c in candles]
        outcome = scan_trade_outcome(
            candles,
            open_times,
            idx,
            signal_ts_ms,
            side,
            raw_entry,
            slipped_entry,
            stop,
            take_1,
            take_2,
            delay,
            int(self.bt["timeout_minutes"]),
            self.bt["outcome_horizons_minutes"],
            traversal_order=self.traversal_order,
        )
        exit_price_slipped = float(outcome["exit_price"]) * (1.0 - self._slippage_sign(side))
        gross_pnl = pnl_for(side, slipped_entry, exit_price_slipped, notional)
        entry_fee = notional * fee_rate
        exit_fee = notional * fee_rate
        net_pnl = gross_pnl - entry_fee - exit_fee
        self.balance += net_pnl
        return_on_margin = (net_pnl / margin * 100.0) if margin else 0.0
        row = {
            "run_id": self.run_id,
            "signal_id": result["signal_id"],
            "symbol": result["symbol"],
            "delay_sec": delay,
            "leverage": leverage,
            "signal_ts": result["timestamp"],
            "entry_ts": iso_ms(int(outcome["entry_ts_ms"])),
            "exit_ts": iso_ms(int(outcome["exit_ts_ms"])),
            "event": result.get("event"),
            "signal": result.get("signal"),
            "side": side,
            "confidence": result.get("confidence"),
            "setup_type": result.get("setup_type"),
            "market_state": result.get("market_state"),
            **self._signal_debug_fields(result),
            "entry_price_raw": raw_entry,
            "entry_price_slipped": slipped_entry,
            "stop_price": stop,
            "take_1": take_1,
            "take_2": take_2,
            "exit_price": exit_price_slipped,
            "exit_reason": outcome["exit_reason"],
            "sl_hit": outcome["sl_hit"],
            "tp1_hit": outcome["tp1_hit"],
            "tp2_hit": outcome["tp2_hit"],
            "timeout_hit": outcome["timeout_hit"],
            "bars_held": outcome["bars_held"],
            "notional": notional,
            "margin": margin,
            "entry_fee": entry_fee,
            "exit_fee": exit_fee,
            "gross_pnl": gross_pnl,
            "net_pnl": net_pnl,
            "return_on_margin_pct": return_on_margin,
            "balance_after": self.balance,
            "mfe_abs": outcome["mfe_abs"],
            "mae_abs": outcome["mae_abs"],
            "mfe_pct": outcome["mfe_pct"],
            "mae_pct": outcome["mae_pct"],
            "price_after_5m": outcome.get("price_after_5m"),
            "price_after_15m": outcome.get("price_after_15m"),
            "price_after_30m": outcome.get("price_after_30m"),
            "price_after_60m": outcome.get("price_after_60m"),
        }
        self.trades.append(row)
        if delay == self.delays[0] and leverage == self.leverages[0]:
            rs.record_risk_stop_outcome(
                self.cfg,
                result["symbol"],
                side,
                net_pnl,
                outcome["exit_reason"],
                iso_ms(int(outcome["exit_ts_ms"])),
            )

    def _signal_debug_fields(self, result: Dict[str, Any]) -> Dict[str, Any]:
        indicators = result.get("indicators") or {}
        plan = result.get("trade_plan") or {}
        return {
            "trigger_reason": result.get("trigger_reason"),
            "rsi_1m": indicators.get("rsi_1m"),
            "rsi_5m": indicators.get("rsi_5m"),
            "rsi_mid_1m": indicators.get("rsi_mid_1m"),
            "rsi_mid_5m": indicators.get("rsi_mid_5m"),
            "rsi_15m": indicators.get("rsi_15m"),
            "rsi_mid_15m": indicators.get("rsi_mid_15m"),
            "market_state_15m": indicators.get("market_state_15m"),
            "atr_1m": indicators.get("atr_1m"),
            "atr_5m": indicators.get("atr_5m"),
            "atr_15m": indicators.get("atr_15m"),
            "atr_pct_1m": indicators.get("atr_pct_1m"),
            "ema_fast_1m": indicators.get("ema_fast_1m"),
            "ema_slow_1m": indicators.get("ema_slow_1m"),
            "ema_fast_5m": indicators.get("ema_fast_5m"),
            "ema_slow_5m": indicators.get("ema_slow_5m"),
            "vwap_1m": indicators.get("vwap_1m"),
            "vwap_5m": indicators.get("vwap_5m"),
            "taker_buy_ratio_1m": indicators.get("taker_buy_ratio_1m"),
            "taker_buy_ratio_5m": indicators.get("taker_buy_ratio_5m"),
            "spread_bps": indicators.get("spread_bps"),
            "book_imbalance": indicators.get("book_imbalance"),
            "risk_distance_pct": plan.get("risk_distance_pct"),
            "net_rr": plan.get("net_rr"),
        }

    def _outcome_row(
        self,
        result: Dict[str, Any],
        side: str,
        raw_entry: float,
        stop: float,
        take_1: Optional[float],
        take_2: Optional[float],
        outcome: Dict[str, Any],
    ) -> Dict[str, Any]:
        return {
            "run_id": self.run_id,
            "signal_id": result["signal_id"],
            "symbol": result["symbol"],
            "signal_ts": result["timestamp"],
            "event": result.get("event"),
            "signal": result.get("signal"),
            "side": side,
            "confidence": result.get("confidence"),
            "setup_type": result.get("setup_type"),
            "market_state": result.get("market_state"),
            **self._signal_debug_fields(result),
            "entry_price_raw": raw_entry,
            "stop_price": stop,
            "take_1": take_1,
            "take_2": take_2,
            "exit_ts": iso_ms(int(outcome["exit_ts_ms"])),
            "exit_price": outcome["exit_price"],
            "exit_reason": outcome["exit_reason"],
            "sl_hit": outcome["sl_hit"],
            "tp1_hit": outcome["tp1_hit"],
            "tp2_hit": outcome["tp2_hit"],
            "timeout_hit": outcome["timeout_hit"],
            "bars_held": outcome["bars_held"],
            "mfe_abs": outcome["mfe_abs"],
            "mae_abs": outcome["mae_abs"],
            "mfe_pct": outcome["mfe_pct"],
            "mae_pct": outcome["mae_pct"],
            "price_after_5m": outcome.get("price_after_5m"),
            "price_after_15m": outcome.get("price_after_15m"),
            "price_after_30m": outcome.get("price_after_30m"),
            "price_after_60m": outcome.get("price_after_60m"),
        }


def round_row(row: Dict[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for k, v in row.items():
        if isinstance(v, float):
            out[k] = round(v, 8)
        else:
            out[k] = v
    return out


def stats_for(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    if not rows:
        return {
            "count": 0, "wins": 0, "losses": 0, "win_rate_pct": 0.0,
            "net_pnl": 0.0, "avg_net_pnl": 0.0,
            "avg_win_abs": 0.0, "avg_loss_abs": 0.0,
            "win_loss_dollar_ratio": 0.0,
            "sl_rate_pct": 0.0, "tp1_rate_pct": 0.0,
            "tp2_rate_pct": 0.0, "timeout_rate_pct": 0.0,
        }
    wins = [r for r in rows if float(r.get("net_pnl", 0)) > 0]
    losses = [r for r in rows if float(r.get("net_pnl", 0)) < 0]
    pnl = sum(float(r.get("net_pnl", 0)) for r in rows)
    n = len(rows)
    # V18: additional profitability and exit-type metrics
    win_pnls = [float(r["net_pnl"]) for r in wins]
    loss_pnls = [float(r["net_pnl"]) for r in losses]
    avg_win_abs = sum(win_pnls) / len(win_pnls) if win_pnls else 0.0
    avg_loss_abs = sum(loss_pnls) / len(loss_pnls) if loss_pnls else 0.0
    win_loss_dollar_ratio = avg_win_abs / abs(avg_loss_abs) if avg_loss_abs != 0 else 0.0
    sl_hits = sum(1 for r in rows if str(r.get("sl_hit")).lower() == "true")
    tp1_hits = sum(1 for r in rows if str(r.get("tp1_hit")).lower() == "true")
    tp2_hits = sum(1 for r in rows if str(r.get("tp2_hit")).lower() == "true")
    timeout_hits = sum(1 for r in rows if str(r.get("timeout_hit")).lower() == "true")
    return {
        "count": n,
        "wins": len(wins),
        "losses": len(losses),
        "win_rate_pct": round(len(wins) / n * 100.0, 2),
        "net_pnl": round(pnl, 6),
        "avg_net_pnl": round(pnl / n, 6),
        "avg_win_abs": round(avg_win_abs, 6),
        "avg_loss_abs": round(avg_loss_abs, 6),
        "win_loss_dollar_ratio": round(win_loss_dollar_ratio, 2),
        "sl_rate_pct": round(sl_hits / n * 100.0, 2),
        "tp1_rate_pct": round(tp1_hits / n * 100.0, 2),
        "tp2_rate_pct": round(tp2_hits / n * 100.0, 2),
        "timeout_rate_pct": round(timeout_hits / n * 100.0, 2),
    }


def grouped_stats(rows: List[Dict[str, Any]], key: str) -> Dict[str, Any]:
    groups: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for row in rows:
        groups[str(row.get(key, ""))].append(row)
    return {k: stats_for(v) for k, v in sorted(groups.items())}


def max_drawdown(rows: List[Dict[str, Any]], initial: float) -> float:
    peak = initial
    max_dd = 0.0
    for row in rows:
        bal = float(row.get("balance_after", peak))
        peak = max(peak, bal)
        if peak > 0:
            max_dd = max(max_dd, (peak - bal) / peak * 100.0)
    return round(max_dd, 4)


def build_metrics(engine: BacktestEngine, duration_sec: float) -> Dict[str, Any]:
    initial = float(engine.bt["initial_balance"])
    rows = engine.trades
    summary = stats_for(rows)
    summary.update(
        {
            "run_id": engine.run_id,
            "signals": len(engine.outcomes),
            "final_balance": round(engine.balance, 6),
            "roi_pct": round((engine.balance - initial) / initial * 100.0, 6),
            "max_drawdown_pct": max_drawdown(rows, initial),
            "duration_sec": round(duration_sec, 2),
        }
    )
    return {
        "summary": summary,
        "by_symbol": grouped_stats(rows, "symbol"),
        "by_event": grouped_stats(rows, "event"),
        "by_delay": grouped_stats(rows, "delay_sec"),
        "by_leverage": grouped_stats(rows, "leverage"),
    }


def write_csv(path: Path, columns: List[str], rows: List[Dict[str, Any]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(round_row(row))


def write_markdown(path: Path, metrics: Dict[str, Any], trade_path: Path, outcome_path: Path) -> None:
    s = metrics["summary"]
    lines = [
        "# Backtest Metrics",
        "",
        f"- Run ID: `{s['run_id']}`",
        f"- Signals: {s['signals']}",
        f"- Trade simulations: {s['count']}",
        f"- Wins/Losses: {s['wins']}/{s['losses']} ({s['win_rate_pct']}%)",
        f"- Net PnL: {s['net_pnl']:+.6f}",
        f"- Final balance: {s['final_balance']:.6f}",
        f"- ROI: {s['roi_pct']:+.4f}%",
        f"- Max drawdown: {s['max_drawdown_pct']:.4f}%",
        f"- Runtime: {s['duration_sec']}s",
        f"- Avg win $: {s.get('avg_win_abs', 0):+.6f}",
        f"- Avg loss $: {s.get('avg_loss_abs', 0):+.6f}",
        f"- Win/Loss $ ratio: {s.get('win_loss_dollar_ratio', 0):.2f}",
        f"- SL rate: {s.get('sl_rate_pct', 0):.2f}%",
        f"- TP1 rate: {s.get('tp1_rate_pct', 0):.2f}%",
        f"- TP2 rate: {s.get('tp2_rate_pct', 0):.2f}%",
        f"- Timeout rate: {s.get('timeout_rate_pct', 0):.2f}%",
        "",
        f"Trades CSV: `{trade_path.name}`",
        f"Outcomes CSV: `{outcome_path.name}`",
        "",
        "## By symbol",
    ]
    for key, val in metrics["by_symbol"].items():
        lines.append(f"- {key}: {val}")
    lines.append("\n## By event")
    for key, val in metrics["by_event"].items():
        lines.append(f"- {key}: {val}")
    lines.append("\n## By delay")
    for key, val in metrics["by_delay"].items():
        lines.append(f"- {key}s: {val}")
    lines.append("\n## By leverage")
    for key, val in metrics["by_leverage"].items():
        lines.append(f"- {key}x: {val}")
    path.write_text("\n".join(lines) + "\n")


def parse_csv_ints(value: Optional[str], default: List[int]) -> List[int]:
    if not value:
        return default
    return [int(x.strip()) for x in value.split(",") if x.strip()]


def parse_end_time(value: Optional[str]) -> datetime:
    if not value:
        return datetime.now(timezone.utc).replace(second=0, microsecond=0)
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    end = datetime.fromisoformat(text)
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    return end.astimezone(timezone.utc).replace(second=0, microsecond=0)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Realistic trading-signal backtest")
    parser.add_argument("--days", type=int, default=None, help="calendar days to fetch")
    parser.add_argument("--end", type=str, default=None, help="UTC end timestamp for a reproducible window, e.g. 2026-06-04T08:00:00Z")
    parser.add_argument("--symbols", type=str, default=None, help="comma-separated symbols")
    parser.add_argument("--delays", type=str, default=None, help="comma-separated entry delays in seconds")
    parser.add_argument("--leverage", type=str, default=None, help="comma-separated leverage values; allowed: 1,2,3")
    parser.add_argument("--traversal-order", type=str, choices=["adverse_first", "favorable_first"], default="adverse_first", help="candle traversal order (default: adverse_first)")
    parser.add_argument("--step", type=int, default=1, help="evaluate only every Nth 1m candle (default 1 = all candles; 2 = 50%% speedup)")
    return parser.parse_args()


def main() -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    t0 = time.time()
    cfg = load_config()
    bt = cfg.setdefault("backtest", {})
    args = parse_args()

    symbols = [s.strip().upper() for s in (args.symbols.split(",") if args.symbols else bt["symbols"]) if s.strip()]
    days = int(args.days if args.days is not None else bt["days"])
    delays = parse_csv_ints(args.delays, [int(x) for x in bt["entry_delay_seconds"]])
    requested_leverages = parse_csv_ints(args.leverage, [int(x) for x in bt["leverage_values"]])
    max_leverage = min(int(cfg.get("risk", {}).get("max_leverage", 3)), int(bt.get("default_leverage", 3)), 3)
    leverages = [x for x in requested_leverages if x in (1, 2, 3) and x <= max_leverage]
    if not leverages:
        raise ValueError("No valid leverage values. Allowed values are 1, 2, 3 within risk.max_leverage.")

    end = parse_end_time(args.end)
    start = end - timedelta(days=days)
    start_ms, end_ms = utc_ms(start), utc_ms(end)
    symbol_data: Dict[str, Dict[str, List[Dict[str, float]]]] = {}
    for symbol in symbols:
        print(f"[*] Downloading {symbol}: {days} calendar days, 1m and 5m public klines")
        candles_1m = fetch_klines_cached(symbol, "1m", start_ms, end_ms)
        candles_5m = fetch_klines_cached(symbol, "5m", start_ms, end_ms)
        higher_tf = str(cfg.get("higher_context_timeframe", "15m") or "")
        candles_15m = fetch_klines_cached(symbol, higher_tf, start_ms, end_ms) if higher_tf else []
        expected_1m = days * 24 * 60
        if len(candles_1m) < expected_1m * 0.95:
            raise RuntimeError(f"Insufficient 1m history for {symbol}: got {len(candles_1m)}, expected about {expected_1m}")
        symbol_data[symbol] = {"1m": candles_1m, "5m": candles_5m, "15m": candles_15m}
        print(f"    1m={len(candles_1m)} 5m={len(candles_5m)} 15m={len(candles_15m)} range={iso_ms(int(candles_1m[0]['open_time']))}..{iso_ms(int(candles_1m[-1]['close_time']))}")

    engine = BacktestEngine(cfg, symbol_data, delays, leverages, traversal_order=args.traversal_order, step=args.step)
    engine.run()
    duration = time.time() - t0
    metrics = build_metrics(engine, duration)

    export_dir = ROOT / str(bt.get("export_dir", "reports"))
    export_dir.mkdir(exist_ok=True)
    stamp = engine.run_id
    trades_path = export_dir / f"backtest_trades_{stamp}.csv"
    outcomes_path = export_dir / f"backtest_outcomes_{stamp}.csv"
    metrics_json = export_dir / f"backtest_metrics_{stamp}.json"
    metrics_md = export_dir / f"backtest_metrics_{stamp}.md"

    write_csv(trades_path, TRADE_COLUMNS, engine.trades)
    write_csv(outcomes_path, OUTCOME_COLUMNS, engine.outcomes)
    metrics_json.write_text(json.dumps(metrics, indent=2, ensure_ascii=False) + "\n")
    write_markdown(metrics_md, metrics, trades_path, outcomes_path)

    print("\n[*] Backtest complete")
    print(json.dumps(metrics["summary"], indent=2, ensure_ascii=False))
    print(f"[*] Wrote {trades_path}")
    print(f"[*] Wrote {outcomes_path}")
    print(f"[*] Wrote {metrics_json}")
    print(f"[*] Wrote {metrics_md}")
    return metrics, engine.trades


if __name__ == "__main__":
    main()
