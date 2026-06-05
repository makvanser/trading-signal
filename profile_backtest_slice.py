#!/usr/bin/env python3
"""Local backtest profiler using already cached klines only."""

from __future__ import annotations

import copy
import cProfile
import json
import pstats
import sys
import time
from datetime import timedelta
from pathlib import Path

import backtest_pnl as bt
import run_variant_matrix as vm


def main() -> None:
    symbol = sys.argv[1] if len(sys.argv) > 1 else "TONUSDT"
    ticks = int(sys.argv[2]) if len(sys.argv) > 2 else 2000
    variant = sys.argv[3] if len(sys.argv) > 3 else "short_only_range_conf_58_mid5_46_mid1_75"

    cfg = bt.load_config()
    selected = [item for item in vm.variants() if item["name"] == variant]
    if not selected:
        raise ValueError(f"Unknown variant: {variant}")
    cfg = copy.deepcopy(cfg)
    cfg.setdefault("telegram", {})["enabled"] = False
    cfg.setdefault("backtest", {})["entry_delay_seconds"] = [30]
    cfg.setdefault("backtest", {})["leverage_values"] = [3]
    for path, value in selected[0]["set"].items():
        vm.apply_path(cfg, path, value)

    end = bt.parse_end_time("2026-06-04T08:00:00Z")
    start = end - timedelta(days=30)
    start_ms, end_ms = bt.utc_ms(start), bt.utc_ms(end)
    data = {
        "1m": bt.fetch_klines(symbol, "1m", start_ms, end_ms)[:ticks],
        "5m": bt.fetch_klines(symbol, "5m", start_ms, end_ms),
    }
    engine = bt.BacktestEngine(cfg, {symbol: data}, [30], [3], step=1)

    profiler = cProfile.Profile()
    t0 = time.time()
    profiler.enable()
    engine.run()
    profiler.disable()
    print(json.dumps(bt.build_metrics(engine, time.time() - t0)["summary"], indent=2))
    pstats.Stats(profiler).strip_dirs().sort_stats("cumtime").print_stats(30)


if __name__ == "__main__":
    main()

