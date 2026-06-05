#!/usr/bin/env python3
"""Variant matrix runner for V22 trading-signal.

Downloads public klines once, then runs several in-memory config variants
through the existing BacktestEngine. No live/private endpoints, no orders.
"""

from __future__ import annotations

import argparse
import copy
import json
import shutil
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List

import backtest_pnl as bt


ROOT = Path(__file__).parent.resolve()


def apply_path(cfg: Dict[str, Any], path: str, value: Any) -> None:
    cur = cfg
    parts = path.split(".")
    for part in parts[:-1]:
        cur = cur.setdefault(part, {})
    cur[parts[-1]] = value


def variants() -> List[Dict[str, Any]]:
    return [
        {
            "name": "current_guarded",
            "set": {},
        },
        {
            "name": "normal_conf_65_65",
            "set": {
                "strategy.min_confidence_long": 65,
                "strategy.min_confidence_short": 65,
            },
        },
        {
            "name": "normal_conf_65_58",
            "set": {
                "strategy.min_confidence_long": 65,
                "strategy.min_confidence_short": 58,
            },
        },
        {
            "name": "normal_conf_65_58_long_risk_cap_05",
            "set": {
                "strategy.min_confidence_long": 65,
                "strategy.min_confidence_short": 58,
                "strategy.max_risk_distance_pct_long": 0.5,
            },
        },
        {
            "name": "normal_conf_65_58_long_risk_cap_029",
            "set": {
                "strategy.min_confidence_long": 65,
                "strategy.min_confidence_short": 58,
                "strategy.max_risk_distance_pct_long": 0.29,
            },
        },
        {
            "name": "normal_conf_65_58_filtered",
            "set": {
                "strategy.min_confidence_long": 65,
                "strategy.min_confidence_short": 58,
                "strategy.max_risk_distance_pct_long": 0.29,
                "strategy.block_normal_long_triggers_in_downtrend": True,
                "strategy.max_5m_rsi_for_long_trigger": 70,
                "strategy.max_5m_mid_rsi_for_short_trigger": 46,
            },
        },
        {
            "name": "short_only_conf_58_mid_rsi5_lt_46",
            "set": {
                "strategy.min_confidence_long": 99,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": 46,
            },
        },
        {
            "name": "short_only_conf_55_mid_rsi5_lt_46",
            "set": {
                "strategy.min_confidence_long": 99,
                "strategy.min_confidence_short": 55,
                "strategy.max_5m_mid_rsi_for_short_trigger": 46,
            },
        },
        {
            "name": "short_only_conf_50_mid_rsi5_lt_46",
            "set": {
                "strategy.min_confidence_long": 99,
                "strategy.min_confidence_short": 50,
                "strategy.max_5m_mid_rsi_for_short_trigger": 46,
            },
        },
        {
            "name": "short_only_conf_58_mid_rsi5_lt_48",
            "set": {
                "strategy.min_confidence_long": 99,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": 48,
            },
        },
        {
            "name": "short_only_range_conf_58_mid_rsi5_lt_46",
            "set": {
                "strategy.block_normal_triggers_in_range": False,
                "strategy.min_confidence_long": 99,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": 46,
            },
        },
        {
            "name": "short_only_range_conf_58_mid5_46_mid1_75",
            "set": {
                "strategy.block_normal_triggers_in_range": False,
                "strategy.min_confidence_long": 99,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": 46,
                "strategy.max_1m_mid_rsi_for_short_trigger": 75,
            },
        },
        {
            "name": "short_only_range_conf_58_mid5_46_mid1_75_minrsi1_46",
            "set": {
                "strategy.block_normal_triggers_in_range": False,
                "strategy.min_confidence_long": 99,
                "strategy.min_confidence_short": 58,
                "strategy.min_1m_rsi_for_short_trigger": 46,
                "strategy.max_5m_mid_rsi_for_short_trigger": 46,
                "strategy.max_1m_mid_rsi_for_short_trigger": 75,
            },
        },
        {
            "name": "hf_scalp_bb_55_45",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": None,
                "strategy.max_1m_mid_rsi_for_short_trigger": None,
                "strategy.block_normal_triggers_in_range": False,
                "scalp_mode.enabled": True,
                "scalp_mode.cooldown_seconds": 0,
                "scalp_mode.rsi_oversold_threshold": 45,
                "scalp_mode.rsi_overbought_threshold": 55,
                "scalp_mode.bb_tolerance_pct": 0.12,
                "scalp_mode.stop_atr_mult": 0.55,
                "scalp_mode.take_atr_mult": 0.65,
            },
        },
        {
            "name": "hf_scalp_bb_52_48",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": None,
                "strategy.max_1m_mid_rsi_for_short_trigger": None,
                "strategy.block_normal_triggers_in_range": False,
                "scalp_mode.enabled": True,
                "scalp_mode.cooldown_seconds": 0,
                "scalp_mode.rsi_oversold_threshold": 48,
                "scalp_mode.rsi_overbought_threshold": 52,
                "scalp_mode.bb_tolerance_pct": 0.18,
                "scalp_mode.stop_atr_mult": 0.55,
                "scalp_mode.take_atr_mult": 0.65,
            },
        },
        {
            "name": "hf_scalp_momo_55_45",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": None,
                "strategy.max_1m_mid_rsi_for_short_trigger": None,
                "strategy.block_normal_triggers_in_range": False,
                "scalp_mode.enabled": True,
                "scalp_mode.direction": "momentum",
                "scalp_mode.cooldown_seconds": 0,
                "scalp_mode.rsi_oversold_threshold": 45,
                "scalp_mode.rsi_overbought_threshold": 55,
                "scalp_mode.bb_tolerance_pct": 0.12,
                "scalp_mode.stop_atr_mult": 0.55,
                "scalp_mode.take_atr_mult": 0.65,
            },
        },
        {
            "name": "hf_scalp_momo_60_40",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": None,
                "strategy.max_1m_mid_rsi_for_short_trigger": None,
                "strategy.block_normal_triggers_in_range": False,
                "scalp_mode.enabled": True,
                "scalp_mode.direction": "momentum",
                "scalp_mode.cooldown_seconds": 0,
                "scalp_mode.rsi_oversold_threshold": 40,
                "scalp_mode.rsi_overbought_threshold": 60,
                "scalp_mode.bb_tolerance_pct": 0.08,
                "scalp_mode.stop_atr_mult": 0.55,
                "scalp_mode.take_atr_mult": 0.65,
            },
        },
        {
            "name": "mtf_scalp_flow_balanced",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": None,
                "strategy.max_1m_mid_rsi_for_short_trigger": None,
                "strategy.min_1m_rsi_for_short_trigger": 0,
                "strategy.block_normal_triggers_in_range": False,
                "strategy.ema_fast_period": 9,
                "strategy.ema_slow_period": 21,
                "strategy.vwap_period": 96,
                "strategy.taker_ratio_period": 20,
                "scalp_mode.enabled": False,
                "mtf_scalp_mode.enabled": True,
                "mtf_scalp_mode.exclusive": True,
                "mtf_scalp_mode.cooldown_seconds": 0,
                "mtf_scalp_mode.confidence": 68,
                "mtf_scalp_mode.min_taker_ratio_long": 0.54,
                "mtf_scalp_mode.max_taker_ratio_short": 0.46,
                "mtf_scalp_mode.min_atr_pct_1m": 0.02,
                "mtf_scalp_mode.max_atr_pct_1m": 0.35,
                "mtf_scalp_mode.max_vwap_distance_atr": 2.2,
                "mtf_scalp_mode.stop_atr_mult": 0.9,
                "mtf_scalp_mode.take_atr_mult": 1.35,
                "mtf_scalp_mode.take2_atr_mult": 2.0,
            },
        },
        {
            "name": "mtf_scalp_flow_strict",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": None,
                "strategy.max_1m_mid_rsi_for_short_trigger": None,
                "strategy.min_1m_rsi_for_short_trigger": 0,
                "strategy.block_normal_triggers_in_range": False,
                "strategy.ema_fast_period": 9,
                "strategy.ema_slow_period": 21,
                "strategy.vwap_period": 96,
                "strategy.taker_ratio_period": 20,
                "scalp_mode.enabled": False,
                "mtf_scalp_mode.enabled": True,
                "mtf_scalp_mode.exclusive": True,
                "mtf_scalp_mode.cooldown_seconds": 0,
                "mtf_scalp_mode.confidence": 70,
                "mtf_scalp_mode.min_taker_ratio_long": 0.57,
                "mtf_scalp_mode.max_taker_ratio_short": 0.43,
                "mtf_scalp_mode.min_atr_pct_1m": 0.025,
                "mtf_scalp_mode.max_atr_pct_1m": 0.28,
                "mtf_scalp_mode.max_vwap_distance_atr": 1.5,
                "mtf_scalp_mode.stop_atr_mult": 0.85,
                "mtf_scalp_mode.take_atr_mult": 1.45,
                "mtf_scalp_mode.take2_atr_mult": 2.2,
            },
        },
        {
            "name": "mtf_scalp_flow_fast",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": None,
                "strategy.max_1m_mid_rsi_for_short_trigger": None,
                "strategy.min_1m_rsi_for_short_trigger": 0,
                "strategy.block_normal_triggers_in_range": False,
                "strategy.ema_fast_period": 8,
                "strategy.ema_slow_period": 18,
                "strategy.vwap_period": 48,
                "strategy.taker_ratio_period": 12,
                "scalp_mode.enabled": False,
                "mtf_scalp_mode.enabled": True,
                "mtf_scalp_mode.exclusive": True,
                "mtf_scalp_mode.cooldown_seconds": 0,
                "mtf_scalp_mode.confidence": 66,
                "mtf_scalp_mode.min_taker_ratio_long": 0.52,
                "mtf_scalp_mode.max_taker_ratio_short": 0.48,
                "mtf_scalp_mode.min_atr_pct_1m": 0.015,
                "mtf_scalp_mode.max_atr_pct_1m": 0.45,
                "mtf_scalp_mode.max_vwap_distance_atr": 2.8,
                "mtf_scalp_mode.stop_atr_mult": 0.8,
                "mtf_scalp_mode.take_atr_mult": 1.15,
                "mtf_scalp_mode.take2_atr_mult": 1.75,
            },
        },
        {
            "name": "mtf_scalp_flow_session_13_18_20",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": None,
                "strategy.max_1m_mid_rsi_for_short_trigger": None,
                "strategy.min_1m_rsi_for_short_trigger": 0,
                "strategy.block_normal_triggers_in_range": False,
                "strategy.ema_fast_period": 8,
                "strategy.ema_slow_period": 18,
                "strategy.vwap_period": 48,
                "strategy.taker_ratio_period": 12,
                "scalp_mode.enabled": False,
                "mtf_scalp_mode.enabled": True,
                "mtf_scalp_mode.exclusive": True,
                "mtf_scalp_mode.cooldown_seconds": 0,
                "mtf_scalp_mode.active_hours_utc": [13, 18, 20],
                "mtf_scalp_mode.disabled_long_symbols": ["TONUSDT", "BNBUSDT", "XRPUSDT", "BTCUSDT"],
                "mtf_scalp_mode.disabled_short_symbols": ["BNBUSDT", "XRPUSDT", "BTCUSDT"],
                "mtf_scalp_mode.confidence": 66,
                "mtf_scalp_mode.min_taker_ratio_long": 0.52,
                "mtf_scalp_mode.max_taker_ratio_short": 0.48,
                "mtf_scalp_mode.min_atr_pct_1m": 0.015,
                "mtf_scalp_mode.max_atr_pct_1m": 0.45,
                "mtf_scalp_mode.max_vwap_distance_atr": 2.8,
                "mtf_scalp_mode.stop_atr_mult": 0.8,
                "mtf_scalp_mode.take_atr_mult": 1.15,
                "mtf_scalp_mode.take2_atr_mult": 1.75,
            },
        },
        {
            "name": "mtf_scalp_flow_session_core",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": None,
                "strategy.max_1m_mid_rsi_for_short_trigger": None,
                "strategy.min_1m_rsi_for_short_trigger": 0,
                "strategy.block_normal_triggers_in_range": False,
                "strategy.ema_fast_period": 8,
                "strategy.ema_slow_period": 18,
                "strategy.vwap_period": 48,
                "strategy.taker_ratio_period": 12,
                "scalp_mode.enabled": False,
                "mtf_scalp_mode.enabled": True,
                "mtf_scalp_mode.exclusive": True,
                "mtf_scalp_mode.cooldown_seconds": 0,
                "mtf_scalp_mode.active_hours_utc": [4, 9, 13, 18, 20],
                "mtf_scalp_mode.allowed_symbols": ["DOGEUSDT", "AVAXUSDT", "SOLUSDT", "ETHUSDT", "ADAUSDT", "TONUSDT"],
                "mtf_scalp_mode.disabled_long_symbols": ["TONUSDT"],
                "mtf_scalp_mode.confidence": 66,
                "mtf_scalp_mode.min_taker_ratio_long": 0.52,
                "mtf_scalp_mode.max_taker_ratio_short": 0.48,
                "mtf_scalp_mode.min_atr_pct_1m": 0.015,
                "mtf_scalp_mode.max_atr_pct_1m": 0.45,
                "mtf_scalp_mode.max_vwap_distance_atr": 2.8,
                "mtf_scalp_mode.stop_atr_mult": 0.8,
                "mtf_scalp_mode.take_atr_mult": 1.15,
                "mtf_scalp_mode.take2_atr_mult": 1.75,
            },
        },
        {
            "name": "mtf_scalp_flow_core_no_ton_bad_hours",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": None,
                "strategy.max_1m_mid_rsi_for_short_trigger": None,
                "strategy.min_1m_rsi_for_short_trigger": 0,
                "strategy.block_normal_triggers_in_range": False,
                "strategy.ema_fast_period": 8,
                "strategy.ema_slow_period": 18,
                "strategy.vwap_period": 48,
                "strategy.taker_ratio_period": 12,
                "scalp_mode.enabled": False,
                "mtf_scalp_mode.enabled": True,
                "mtf_scalp_mode.exclusive": True,
                "mtf_scalp_mode.cooldown_seconds": 0,
                "mtf_scalp_mode.active_hours_utc": [4, 9, 13, 18, 20],
                "mtf_scalp_mode.allowed_symbols": ["DOGEUSDT", "AVAXUSDT", "SOLUSDT", "ETHUSDT", "ADAUSDT", "TONUSDT"],
                "mtf_scalp_mode.disabled_long_symbols": ["TONUSDT"],
                "mtf_scalp_mode.disabled_symbol_side_hours": ["TONUSDT:SHORT:4", "TONUSDT:SHORT:13"],
                "mtf_scalp_mode.confidence": 66,
                "mtf_scalp_mode.min_taker_ratio_long": 0.52,
                "mtf_scalp_mode.max_taker_ratio_short": 0.48,
                "mtf_scalp_mode.min_atr_pct_1m": 0.015,
                "mtf_scalp_mode.max_atr_pct_1m": 0.45,
                "mtf_scalp_mode.max_vwap_distance_atr": 2.8,
                "mtf_scalp_mode.stop_atr_mult": 0.8,
                "mtf_scalp_mode.take_atr_mult": 1.15,
                "mtf_scalp_mode.take2_atr_mult": 1.75,
            },
        },
        {
            "name": "mtf_scalp_flow_core_no_ton_bad_hours_atr324",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": None,
                "strategy.max_1m_mid_rsi_for_short_trigger": None,
                "strategy.min_1m_rsi_for_short_trigger": 0,
                "strategy.block_normal_triggers_in_range": False,
                "strategy.ema_fast_period": 8,
                "strategy.ema_slow_period": 18,
                "strategy.vwap_period": 48,
                "strategy.taker_ratio_period": 12,
                "scalp_mode.enabled": False,
                "mtf_scalp_mode.enabled": True,
                "mtf_scalp_mode.exclusive": True,
                "mtf_scalp_mode.cooldown_seconds": 0,
                "mtf_scalp_mode.active_hours_utc": [4, 9, 13, 18, 20],
                "mtf_scalp_mode.allowed_symbols": ["DOGEUSDT", "AVAXUSDT", "SOLUSDT", "ETHUSDT", "ADAUSDT", "TONUSDT"],
                "mtf_scalp_mode.disabled_long_symbols": ["TONUSDT"],
                "mtf_scalp_mode.disabled_symbol_side_hours": ["TONUSDT:SHORT:4", "TONUSDT:SHORT:13"],
                "mtf_scalp_mode.confidence": 66,
                "mtf_scalp_mode.min_taker_ratio_long": 0.52,
                "mtf_scalp_mode.max_taker_ratio_short": 0.48,
                "mtf_scalp_mode.min_atr_pct_1m": 0.324,
                "mtf_scalp_mode.max_atr_pct_1m": 0.45,
                "mtf_scalp_mode.max_vwap_distance_atr": 2.8,
                "mtf_scalp_mode.stop_atr_mult": 0.8,
                "mtf_scalp_mode.take_atr_mult": 1.15,
                "mtf_scalp_mode.take2_atr_mult": 1.75,
            },
        },
        {
            "name": "mtf_scalp_flow_session_expanded",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": None,
                "strategy.max_1m_mid_rsi_for_short_trigger": None,
                "strategy.min_1m_rsi_for_short_trigger": 0,
                "strategy.block_normal_triggers_in_range": False,
                "strategy.ema_fast_period": 8,
                "strategy.ema_slow_period": 18,
                "strategy.vwap_period": 48,
                "strategy.taker_ratio_period": 12,
                "scalp_mode.enabled": False,
                "mtf_scalp_mode.enabled": True,
                "mtf_scalp_mode.exclusive": True,
                "mtf_scalp_mode.cooldown_seconds": 0,
                "mtf_scalp_mode.active_hours_utc": [4, 13, 15, 18, 20],
                "mtf_scalp_mode.disabled_long_symbols": ["TONUSDT", "BNBUSDT", "XRPUSDT", "BTCUSDT"],
                "mtf_scalp_mode.disabled_short_symbols": ["BNBUSDT", "XRPUSDT", "BTCUSDT"],
                "mtf_scalp_mode.confidence": 66,
                "mtf_scalp_mode.min_taker_ratio_long": 0.52,
                "mtf_scalp_mode.max_taker_ratio_short": 0.48,
                "mtf_scalp_mode.min_atr_pct_1m": 0.015,
                "mtf_scalp_mode.max_atr_pct_1m": 0.45,
                "mtf_scalp_mode.max_vwap_distance_atr": 2.8,
                "mtf_scalp_mode.stop_atr_mult": 0.8,
                "mtf_scalp_mode.take_atr_mult": 1.15,
                "mtf_scalp_mode.take2_atr_mult": 1.75,
            },
        },
        {
            "name": "short_only_range_conf_58_mid5_48_mid1_75",
            "set": {
                "strategy.block_normal_triggers_in_range": False,
                "strategy.min_confidence_long": 99,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": 48,
                "strategy.max_1m_mid_rsi_for_short_trigger": 75,
            },
        },
        {
            "name": "short_only_range_conf_58_mid5_50_mid1_75",
            "set": {
                "strategy.block_normal_triggers_in_range": False,
                "strategy.min_confidence_long": 99,
                "strategy.min_confidence_short": 58,
                "strategy.max_5m_mid_rsi_for_short_trigger": 50,
                "strategy.max_1m_mid_rsi_for_short_trigger": 75,
            },
        },
        {
            "name": "allow_range_high_conf",
            "set": {
                "strategy.block_normal_triggers_in_range": False,
                "strategy.min_confidence_long": 70,
                "strategy.min_confidence_short": 65,
            },
        },
        {
            "name": "allow_range_conf_65_65",
            "set": {
                "strategy.block_normal_triggers_in_range": False,
                "strategy.min_confidence_long": 65,
                "strategy.min_confidence_short": 65,
            },
        },
        {
            "name": "allow_range_conf_58_58",
            "set": {
                "strategy.block_normal_triggers_in_range": False,
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
            },
        },
        {
            "name": "normal_conf_58_58_guarded",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
            },
        },
        {
            "name": "no_bb_block_conf_65_65",
            "set": {
                "strategy.min_confidence_long": 65,
                "strategy.min_confidence_short": 65,
                "strategy.block_normal_long_trigger_near_5m_upper": False,
                "strategy.block_normal_short_trigger_near_5m_lower": False,
            },
        },
        {
            "name": "no_bb_block_conf_58_58",
            "set": {
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.block_normal_long_trigger_near_5m_upper": False,
                "strategy.block_normal_short_trigger_near_5m_lower": False,
            },
        },
        {
            "name": "short_only_conf_58",
            "set": {
                "strategy.min_confidence_long": 99,
                "strategy.min_confidence_short": 58,
                "strategy.block_normal_long_trigger_near_5m_upper": False,
                "strategy.block_normal_short_trigger_near_5m_lower": False,
            },
        },
        {
            "name": "short_only_conf_65",
            "set": {
                "strategy.min_confidence_long": 99,
                "strategy.min_confidence_short": 65,
                "strategy.block_normal_long_trigger_near_5m_upper": False,
                "strategy.block_normal_short_trigger_near_5m_lower": False,
            },
        },
        {
            "name": "short_only_range_conf_58",
            "set": {
                "strategy.block_normal_triggers_in_range": False,
                "strategy.min_confidence_long": 99,
                "strategy.min_confidence_short": 58,
                "strategy.block_normal_long_trigger_near_5m_upper": False,
                "strategy.block_normal_short_trigger_near_5m_lower": False,
            },
        },
        {
            "name": "wide_normal_conf_58_58",
            "set": {
                "strategy.block_normal_triggers_in_range": False,
                "strategy.min_confidence_long": 58,
                "strategy.min_confidence_short": 58,
                "strategy.block_normal_long_trigger_near_5m_upper": False,
                "strategy.block_normal_short_trigger_near_5m_lower": False,
            },
        },
        {
            "name": "knife_probe_only",
            "set": {
                "knife_mode.knife_probe_enabled": True,
            },
        },
        {
            "name": "breakdown_confirm_only",
            "set": {
                "rocket_mode.breakdown_confirm_enabled": True,
            },
        },
        {
            "name": "specials_on_guarded_normal",
            "set": {
                "knife_mode.knife_probe_enabled": True,
                "rocket_mode.breakdown_confirm_enabled": True,
            },
        },
        {
            "name": "balanced_active",
            "set": {
                "strategy.min_confidence_long": 65,
                "strategy.min_confidence_short": 65,
                "knife_mode.knife_probe_enabled": True,
                "rocket_mode.breakdown_confirm_enabled": False,
            },
        },
    ]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run V22 backtest variant matrix")
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--end", type=str, default=None, help="UTC end timestamp for a reproducible window, e.g. 2026-06-04T08:00:00Z")
    parser.add_argument("--symbols", type=str, default="TONUSDT,SOLUSDT,DOGEUSDT,XRPUSDT")
    parser.add_argument("--delays", type=str, default="30")
    parser.add_argument("--leverage", type=str, default="3")
    parser.add_argument("--step", type=int, default=20)
    parser.add_argument("--variant", type=str, default=None, help="run only one variant by name")
    parser.add_argument("--export-trades", action="store_true", help="write per-variant trades and outcomes CSV files")
    return parser.parse_args()


def reset_bt_state() -> None:
    if bt.STATE.exists():
        shutil.rmtree(bt.STATE, ignore_errors=True)
    bt.STATE.mkdir(exist_ok=True)


def main() -> None:
    args = parse_args()
    base_cfg = bt.load_config()
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    delays = bt.parse_csv_ints(args.delays, [30])
    leverages = bt.parse_csv_ints(args.leverage, [3])

    end = bt.parse_end_time(args.end)
    start = end - timedelta(days=args.days)
    start_ms, end_ms = bt.utc_ms(start), bt.utc_ms(end)
    symbol_data: Dict[str, Dict[str, List[Dict[str, float]]]] = {}
    for symbol in symbols:
        print(f"[*] Downloading {symbol}: {args.days}d")
        symbol_data[symbol] = {
            "1m": bt.fetch_klines_cached(symbol, "1m", start_ms, end_ms),
            "5m": bt.fetch_klines_cached(symbol, "5m", start_ms, end_ms),
            "15m": bt.fetch_klines_cached(symbol, str(base_cfg.get("higher_context_timeframe", "15m")), start_ms, end_ms),
        }

    selected = variants()
    if args.variant:
        selected = [item for item in selected if item["name"] == args.variant]
        if not selected:
            raise ValueError(f"Unknown variant: {args.variant}")

    rows = []
    out_dir = ROOT / "reports"
    out_dir.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    for item in selected:
        cfg = copy.deepcopy(base_cfg)
        cfg.setdefault("telegram", {})["enabled"] = False
        cfg.setdefault("backtest", {})["entry_delay_seconds"] = delays
        cfg.setdefault("backtest", {})["leverage_values"] = leverages
        for path, value in item["set"].items():
            apply_path(cfg, path, value)
        reset_bt_state()
        started = time.time()
        engine = bt.BacktestEngine(cfg, symbol_data, delays, leverages, step=args.step)
        engine.run()
        metrics = bt.build_metrics(engine, time.time() - started)
        summary = metrics["summary"]
        if args.export_trades:
            safe_name = item["name"].replace("/", "_")
            bt.write_csv(out_dir / f"variant_trades_{safe_name}_{stamp}.csv", bt.TRADE_COLUMNS, engine.trades)
            bt.write_csv(out_dir / f"variant_outcomes_{safe_name}_{stamp}.csv", bt.OUTCOME_COLUMNS, engine.outcomes)
        row = {
            "variant": item["name"],
            "signals": summary["signals"],
            "count": summary["count"],
            "wins": summary["wins"],
            "losses": summary["losses"],
            "win_rate_pct": summary["win_rate_pct"],
            "net_pnl": summary["net_pnl"],
            "roi_pct": summary["roi_pct"],
            "max_drawdown_pct": summary["max_drawdown_pct"],
            "by_symbol": metrics["by_symbol"],
            "by_delay": metrics["by_delay"],
            "by_event": metrics["by_event"],
        }
        rows.append(row)
        print(json.dumps(row, ensure_ascii=False))

    out_path = out_dir / f"variant_matrix_{stamp}.json"
    out_path.write_text(json.dumps(rows, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"[*] Wrote {out_path}")


if __name__ == "__main__":
    main()
