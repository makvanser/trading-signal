#!/usr/bin/env python3
"""Walk-forward audit for symbol:side:hour filters.

The script derives bad symbol/side/hour slices from a train window and tests
the generated blacklist on the following test window. It uses the existing
BacktestEngine and public kline cache; no private endpoints or orders.
"""

from __future__ import annotations

import argparse
import copy
import json
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

import backtest_pnl as bt


ROOT = Path(__file__).parent.resolve()


def parse_symbols(value: str) -> List[str]:
    return [s.strip().upper() for s in value.split(",") if s.strip()]


def parse_iso(value: str) -> datetime:
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).replace(second=0, microsecond=0)


def signal_dt(row: Dict[str, Any]) -> datetime:
    text = str(row.get("signal_ts", "")).replace("Z", "+00:00")
    return datetime.fromisoformat(text).astimezone(timezone.utc)


def group_key(row: Dict[str, Any]) -> str:
    hour = signal_dt(row).hour
    return f"{str(row.get('symbol', '')).upper()}:{str(row.get('side', '')).upper()}:{hour}"


def filter_rows(rows: List[Dict[str, Any]], start: datetime, end: datetime) -> List[Dict[str, Any]]:
    out = []
    for row in rows:
        ts = signal_dt(row)
        if start <= ts < end:
            out.append(row)
    return out


def derive_blacklist(rows: List[Dict[str, Any]], min_count: int, max_avg_pnl: float) -> List[str]:
    groups: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for row in rows:
        groups[group_key(row)].append(row)
    disabled = []
    for key, items in groups.items():
        if len(items) < min_count:
            continue
        pnl = sum(float(r.get("net_pnl", 0.0)) for r in items)
        avg = pnl / len(items)
        if avg <= max_avg_pnl:
            disabled.append(key)
    return sorted(disabled)


def merge_disabled(cfg: Dict[str, Any], disabled: List[str]) -> None:
    mtf = cfg.setdefault("mtf_scalp_mode", {})
    existing = {str(x).upper() for x in mtf.get("disabled_symbol_side_hours", [])}
    existing.update(str(x).upper() for x in disabled)
    mtf["disabled_symbol_side_hours"] = sorted(existing)


def clear_disabled_symbol_side_hours(cfg: Dict[str, Any]) -> List[str]:
    mtf = cfg.setdefault("mtf_scalp_mode", {})
    existing = [str(x).upper() for x in mtf.get("disabled_symbol_side_hours", [])]
    mtf["disabled_symbol_side_hours"] = []
    return existing


def fetch_symbol_data(symbols: List[str], start: datetime, end: datetime, higher_tf: str) -> Dict[str, Dict[str, List[Dict[str, float]]]]:
    start_ms, end_ms = bt.utc_ms(start), bt.utc_ms(end)
    data: Dict[str, Dict[str, List[Dict[str, float]]]] = {}
    for symbol in symbols:
        print(f"[*] Loading {symbol}: {start.isoformat()}..{end.isoformat()}")
        data[symbol] = {
            "1m": bt.fetch_klines_cached(symbol, "1m", start_ms, end_ms),
            "5m": bt.fetch_klines_cached(symbol, "5m", start_ms, end_ms),
            "15m": bt.fetch_klines_cached(symbol, higher_tf, start_ms, end_ms) if higher_tf else [],
        }
    return data


def run_engine(cfg: Dict[str, Any], symbol_data: Dict[str, Dict[str, List[Dict[str, float]]]], delays: List[int], leverages: List[int], step: int) -> bt.BacktestEngine:
    engine = bt.BacktestEngine(cfg, symbol_data, delays, leverages, step=step)
    engine.run()
    return engine


def stats(rows: List[Dict[str, Any]], initial_balance: float) -> Dict[str, Any]:
    s = bt.stats_for(rows)
    s["signals"] = len({r.get("signal_id") for r in rows})
    s["roi_pct"] = round(s["net_pnl"] / initial_balance * 100.0, 6) if initial_balance else 0.0
    s["max_drawdown_pct"] = bt.max_drawdown(rows, initial_balance)
    return s


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Walk-forward symbol:side:hour filter audit")
    parser.add_argument("--end", default="2026-06-04T08:00:00Z")
    parser.add_argument("--train-days", type=int, default=20)
    parser.add_argument("--test-days", type=int, default=10)
    parser.add_argument("--symbols", default="TONUSDT,SOLUSDT,DOGEUSDT,XRPUSDT,BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,AVAXUSDT")
    parser.add_argument("--delays", default="30")
    parser.add_argument("--leverage", default="3")
    parser.add_argument("--step", type=int, default=1)
    parser.add_argument("--min-count", type=int, default=5)
    parser.add_argument("--max-avg-pnl", type=float, default=-0.000001)
    parser.add_argument("--keep-existing-disabled", action="store_true", help="keep config disabled_symbol_side_hours during train/test")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    base_cfg = bt.load_config()
    symbols = parse_symbols(args.symbols)
    delays = bt.parse_csv_ints(args.delays, [30])
    leverages = bt.parse_csv_ints(args.leverage, [3])
    end = parse_iso(args.end)
    test_start = end - timedelta(days=args.test_days)
    start = test_start - timedelta(days=args.train_days)
    higher_tf = str(base_cfg.get("higher_context_timeframe", "15m") or "")
    symbol_data = fetch_symbol_data(symbols, start, end, higher_tf)

    train_cfg = copy.deepcopy(base_cfg)
    train_cfg.setdefault("telegram", {})["enabled"] = False
    train_cfg.setdefault("backtest", {})["entry_delay_seconds"] = delays
    train_cfg.setdefault("backtest", {})["leverage_values"] = leverages
    existing_disabled = []
    if not args.keep_existing_disabled:
        existing_disabled = clear_disabled_symbol_side_hours(train_cfg)
    t0 = time.time()
    train_engine = run_engine(train_cfg, symbol_data, delays, leverages, args.step)
    train_rows = filter_rows(train_engine.trades, start, test_start)
    disabled = derive_blacklist(train_rows, args.min_count, args.max_avg_pnl)

    test_cfg = copy.deepcopy(base_cfg)
    test_cfg.setdefault("telegram", {})["enabled"] = False
    test_cfg.setdefault("backtest", {})["entry_delay_seconds"] = delays
    test_cfg.setdefault("backtest", {})["leverage_values"] = leverages
    if not args.keep_existing_disabled:
        clear_disabled_symbol_side_hours(test_cfg)
    merge_disabled(test_cfg, disabled)
    test_engine = run_engine(test_cfg, symbol_data, delays, leverages, args.step)
    test_rows = filter_rows(test_engine.trades, test_start, end)

    initial = float(base_cfg.get("backtest", {}).get("initial_balance", 1000.0))
    report = {
        "window": {
            "start": start.isoformat(),
            "train_end": test_start.isoformat(),
            "end": end.isoformat(),
            "train_days": args.train_days,
            "test_days": args.test_days,
        },
        "params": {
            "symbols": symbols,
            "min_count": args.min_count,
            "max_avg_pnl": args.max_avg_pnl,
            "step": args.step,
            "delays": delays,
            "leverages": leverages,
        },
        "derived_disabled_symbol_side_hours": disabled,
        "config_disabled_symbol_side_hours": existing_disabled,
        "train": stats(train_rows, initial),
        "test_with_filter": stats(test_rows, initial),
        "duration_sec": round(time.time() - t0, 2),
    }

    out_dir = ROOT / "reports"
    out_dir.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    out_path = out_dir / f"walk_forward_filter_{stamp}.json"
    out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False))
    print(f"[*] Wrote {out_path}")


if __name__ == "__main__":
    main()
