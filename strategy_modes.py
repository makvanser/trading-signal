"""Strategy mode classifiers: KNIFE (catch falling knife), ROCKET (momentum breakout), BREAKDOWN (bearish momentum continuation).

Extracted from run_signal.py classify_snapshot() for modularity.
Each handler receives a context dict with precomputed values and mutates
res/levels in place. Returns True if the handler set a non-WAIT event.
"""

from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

try:
    from run_signal import (
        active_bucket,
        attempts_for,
        build_trade_plan,
        candle_range,
        lower_wick_ratio,
        rr_long,
        rr_short,
        round_price,
        safe_float,
        set_event,
    )
except ImportError:
    # Fallback stubs for standalone import
    _stubs_loaded = False

    def _ensure_run_signal():
        global _stubs_loaded
        if not _stubs_loaded:
            import run_signal as _rs
            globals().update({k: getattr(_rs, k) for k in [
                "active_bucket", "attempts_for", "build_trade_plan",
                "candle_range", "lower_wick_ratio", "rr_long", "rr_short",
                "round_price", "safe_float", "set_event",
            ] if hasattr(_rs, k)})
            _stubs_loaded = True

    _ensure_run_signal()


# ── KNIFE consecutive losses state (session-based adaptive kill-switch) ──
def _knife_losses_path() -> Path:
    return Path(__file__).parent / "state" / "knife_consecutive_losses.json"


def _load_knife_losses() -> Dict[str, int]:
    path = _knife_losses_path()
    if not path.exists():
        return {}
    try:
        import json
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _save_knife_losses(data: Dict[str, int]) -> None:
    try:
        import json
        path = _knife_losses_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data, indent=2), encoding="utf-8")
    except Exception:
        pass


def _knife_consecutive_losses(symbol: str = "") -> int:
    key = symbol or "_global"
    return _load_knife_losses().get(key, 0)


def _increment_knife_losses(symbol: str = "") -> None:
    key = symbol or "_global"
    data = _load_knife_losses()
    data[key] = data.get(key, 0) + 1
    _save_knife_losses(data)


def _reset_knife_losses(symbol: str = "") -> None:
    key = symbol or "_global"
    data = _load_knife_losses()
    data.pop(key, None)
    _save_knife_losses(data)


def _knife_pending(res: Dict[str, Any], levels: Dict[str, Any], ctx: Dict[str, Any], knife_active: Dict[str, Any], full_active: Optional[Dict[str, Any]]) -> bool:
    """Handle active KNIFE state machine: cancel/probe/confirm. Returns True if event set."""
    knife_cfg = ctx["knife_cfg"]
    price = ctx["price"]
    atr_ref = ctx["atr_ref"]
    local_low = ctx["local_low"]
    resistance = ctx["resistance"]
    last = ctx["last"]
    prev = ctx["prev"]
    vol1 = ctx["vol1"]
    vol1_ma = ctx["vol1_ma"]
    vol_strong = ctx["vol_strong"]
    middle = ctx["middle"]
    primary_bounce = ctx["primary_bounce"]

    stage = str(knife_active.get("stage") or knife_active.get("knife_stage") or "watch")
    attempts = int(knife_active.get("attempt_count", attempts_for(full_active, "knife")) or 1)
    active_low = safe_float(knife_active.get("local_low"), local_low)
    active_reclaim = safe_float(knife_active.get("reclaim_level"), max(active_low + atr_ref * 0.4, price))
    active_stop = safe_float(knife_active.get("probe_stop"), active_low - atr_ref * 0.2)
    no_reaction = int(knife_active.get("age_candles", 0)) >= int(knife_cfg.get("cancel_after_candles", 5))
    buyer_gone = vol1_ma > 0 and vol1 < vol1_ma * 0.7
    failed_reclaim = stage == "probe" and price < active_reclaim and ctx["candle_down"]

    if price <= active_stop or price < active_low - atr_ref * 0.05 or no_reaction or failed_reclaim:
        levels["watch_level"] = round_price(active_low)
        levels["reclaim_level"] = round_price(active_reclaim)
        levels["invalidation_level"] = round_price(active_stop)
        res.update({"knife_mode": True, "knife_stage": "cancel", "attempt_count": attempts})
        reason = "local_low/support broken" if price <= active_stop or price < active_low else ("no buyer reaction" if no_reaction else "failed reclaim")
        _increment_knife_losses()
        set_event(res, "KNIFE_CANCEL", "WAIT", 45, "knife_cancel", [reason], "KNIFE cancelled: support can break again; do not average down.", reason)
        return True

    if stage == "probe":
        higher_low = safe_float(last.get("low")) > active_low and safe_float(last.get("close")) > safe_float(prev.get("close"))
        low_held = price > active_stop
        buyer_present = vol1_ma <= 0 or vol1 >= vol1_ma * 0.75
        if low_held and higher_low and price > active_reclaim and buyer_present:
            levels["watch_level"] = round_price(active_low)
            levels["reclaim_level"] = round_price(active_reclaim)
            levels["invalidation_level"] = round_price(active_stop)
            plan = build_trade_plan("KNIFE_CONFIRM", price, active_low, resistance, atr_ref, levels)
            res.update({"knife_mode": True, "knife_stage": "confirmed", "attempt_count": attempts, "probe_entry": knife_active.get("probe_entry"), "probe_stop": round_price(active_stop), "bounce_target_1": plan["take_1"], "bounce_target_2": plan["take_2"], "knife_warning": "high-risk knife catch; support can break again; do not average down", "trade_plan": plan})
            _reset_knife_losses()
            set_event(res, "KNIFE_CONFIRM", "LONG", 63 if vol_strong else 58, "knife_confirmed", ["low held", "higher low on 1m", "reclaim_level crossed", "buyer volume present"], "KNIFE confirmed, but signal-only dry_run; no order will be placed.")
            return True

    else:
        if not knife_cfg.get("knife_probe_enabled", True):
            return False
        bullish_reaction = primary_bounce or lower_wick_ratio(last) >= float(knife_cfg.get("wick_ratio_min", 0.35)) or safe_float(last.get("close")) > max(safe_float(prev.get("high")), safe_float(prev.get("close")))
        stop = active_low - atr_ref * 0.2
        target = min(safe_float(middle, price + atr_ref * 2), price + atr_ref * 3)
        rr = rr_long(price, stop, target)
        close_to_low = abs(price - active_low) <= atr_ref * float(knife_cfg.get("max_probe_distance_from_low_atr", 0.35))
        if close_to_low and bullish_reaction and rr >= float(knife_cfg.get("min_risk_reward", 1.2)):
            levels["watch_level"] = round_price(active_low)
            levels["reclaim_level"] = round_price(max(price + atr_ref * 0.2, safe_float(prev.get("high"))))
            levels["invalidation_level"] = round_price(stop)
            plan = build_trade_plan("KNIFE_PROBE", price, active_low, target, atr_ref, levels)
            res.update({"knife_mode": True, "knife_stage": "probe", "attempt_count": attempts, "probe_entry": round_price(price), "probe_stop": round_price(stop), "bounce_target_1": round_price(target), "bounce_target_2": plan["take_2"], "knife_warning": "high-risk knife catch; probe only, not full position; support can break again; do not average down", "trade_plan": plan})
            set_event(res, "KNIFE_PROBE", "LONG_PROBE", 55, "knife_probe", ["local low made", "1m bullish reaction", "RR >= 1.2", "size 25%"], "High-risk knife catch; probe only 25%, not full position; do not average down.")
            return True
        elif not close_to_low:
            set_event(res, "WAIT", "WAIT", 35, "late_knife_rejected", ["far from local low"], "late knife probe: move already happened; wait for fresh local low.")
            return True

    return False


def _rocket_pending(res: Dict[str, Any], levels: Dict[str, Any], ctx: Dict[str, Any], rocket_active: Dict[str, Any], full_active: Optional[Dict[str, Any]]) -> bool:
    """Handle active ROCKET state machine: cancel/probe/confirm. Returns True if event set."""
    rocket_cfg = ctx["rocket_cfg"]
    price = ctx["price"]
    atr_ref = ctx["atr_ref"]
    support = ctx["support"]
    resistance = ctx["resistance"]
    last = ctx["last"]
    prev = ctx["prev"]
    vol1 = ctx["vol1"]
    vol1_ma = ctx["vol1_ma"]
    vol_strong = ctx["vol_strong"]
    above_middle = ctx["above_middle"]
    breakout = safe_float(rocket_active.get("breakout_level"), safe_float(levels.get("breakout_level", ctx["resistance"]), resistance))
    stop = safe_float(rocket_active.get("rocket_stop"), breakout - atr_ref * 0.25)

    stage = str(rocket_active.get("stage") or rocket_active.get("rocket_stage") or "watch")
    attempts = int(rocket_active.get("attempt_count", attempts_for(full_active, "rocket")) or 1)

    buyer_gone = vol1_ma > 0 and vol1 < vol1_ma * 0.7
    fake_breakout = price < breakout - atr_ref * float(rocket_cfg.get("retest_tolerance_atr_mult", 0.25))
    engulfed = safe_float(last.get("close")) < safe_float(prev.get("low")) and ctx["candle_down"]
    failed_higher_low = stage == "probe" and safe_float(last.get("low")) < safe_float(prev.get("low")) and ctx["candle_down"]
    no_reaction = int(rocket_active.get("age_candles", 0)) >= int(rocket_cfg.get("cancel_after_candles", 5))

    if fake_breakout or buyer_gone or engulfed or failed_higher_low or no_reaction:
        levels["watch_level"] = round_price(breakout)
        levels["breakout_level"] = round_price(breakout)
        levels["retest_level"] = round_price(breakout)
        levels["invalidation_level"] = round_price(stop)
        res.update({"rocket_mode": True, "rocket_stage": "cancel", "attempt_count": attempts})
        reason = "price below breakout_level/resistance" if fake_breakout else ("buyer volume gone" if buyer_gone else ("engulfed breakout candle" if engulfed else ("failed higher low" if failed_higher_low else "no follow-through")))
        set_event(res, "ROCKET_CANCEL", "WAIT", 45, "rocket_cancel", [reason], "ROCKET cancelled: fake breakout risk; do not chase.", reason)
        return True

    if stage == "probe":
        held = price >= breakout and safe_float(last.get("low")) >= breakout - atr_ref * float(rocket_cfg.get("retest_tolerance_atr_mult", 0.25))
        higher_low = safe_float(last.get("low")) >= safe_float(prev.get("low"))
        moving_higher = safe_float(last.get("close")) > safe_float(prev.get("close"))
        buyer_present = vol1_ma <= 0 or vol1 >= vol1_ma * 0.75
        rsi_ok = ctx["rsi1"] is None or ctx["rsi1"] <= float(rocket_cfg.get("max_1m_rsi_for_confirm", 78))
        if held and higher_low and moving_higher and buyer_present and rsi_ok and above_middle:
            levels["watch_level"] = round_price(breakout)
            levels["breakout_level"] = round_price(breakout)
            levels["retest_level"] = round_price(breakout)
            levels["invalidation_level"] = round_price(stop)
            plan = build_trade_plan("ROCKET_CONFIRM", price, support, max(resistance, price + atr_ref * 3), atr_ref, levels)
            plan["take_2"] = round_price(price + max(atr_ref * 3.0, abs(price - stop) * 3.0))
            res.update({"rocket_mode": True, "rocket_stage": "confirmed", "attempt_count": attempts, "rocket_entry": rocket_active.get("rocket_entry"), "rocket_stop": round_price(stop), "rocket_target_1": plan["take_1"], "rocket_target_2": plan["take_2"], "rocket_warning": "momentum entry; fake breakout risk; overbought can persist during breakout", "trade_plan": plan})
            set_event(res, "ROCKET_CONFIRM", "LONG", 66 if vol_strong else 58, "rocket_confirmed", ["breakout level held", "retest/higher low", "price moving higher", "buyer volume present"], "ROCKET confirmed, but signal-only dry_run; no order will be placed.")
            return True

    else:
        if not rocket_cfg.get("rocket_probe_enabled", True):
            return False
        breakout_close = price > breakout
        probe_vol_factor = float(rocket_cfg.get("probe_volume_mult_factor", 0.7))
        buy_vol = vol1_ma <= 0 or vol1 > vol1_ma * float(rocket_cfg.get("volume_spike_mult", 1.5)) * probe_vol_factor
        did_not_fail = safe_float(last.get("low")) >= breakout - atr_ref * 0.1
        too_far = price > breakout + atr_ref * float(rocket_cfg.get("max_probe_distance_from_breakout_atr", 0.5))
        stop = breakout - atr_ref * 0.25
        target = price + atr_ref * 2.0
        rr = rr_long(price, stop, target)
        if too_far:
            set_event(res, "WAIT", "WAIT", 35, "late_rocket_rejected", ["far above breakout"], "late rocket entry: move already happened; do not chase far above breakout level.")
            return True
        elif breakout_close and buy_vol and did_not_fail and rr >= float(rocket_cfg.get("min_risk_reward", 1.2)) and (ctx["rsi1"] is None or ctx["rsi1"] <= float(rocket_cfg.get("max_1m_rsi_for_probe", 82))):
            levels["watch_level"] = round_price(breakout)
            levels["breakout_level"] = round_price(breakout)
            levels["retest_level"] = round_price(breakout)
            levels["invalidation_level"] = round_price(stop)
            plan = build_trade_plan("ROCKET_PROBE", price, support, target, atr_ref, levels)
            res.update({"rocket_mode": True, "rocket_stage": "probe", "attempt_count": attempts, "rocket_entry": round_price(price), "rocket_stop": round_price(stop), "rocket_target_1": round_price(target), "rocket_target_2": plan["take_2"], "rocket_warning": "momentum entry, fake breakout risk; do not chase far above breakout level", "trade_plan": plan})
            set_event(res, "ROCKET_PROBE", "LONG_PROBE", 58, "rocket_probe", ["1m close above breakout", "buying volume above average", "level did not instantly fail", "size 25%"], "Momentum entry, fake breakout risk; probe only 25%; do not chase.")
            return True

    return False


def _breakdown_pending(res: Dict[str, Any], levels: Dict[str, Any], ctx: Dict[str, Any], breakdown_active: Dict[str, Any], full_active: Optional[Dict[str, Any]]) -> bool:
    """Handle active BREAKDOWN state machine: cancel/probe/confirm. Returns True if event set."""
    rocket_cfg = ctx["rocket_cfg"]
    price = ctx["price"]
    atr_ref = ctx["atr_ref"]
    support = ctx["support"]
    last = ctx["last"]
    prev = ctx["prev"]
    vol1 = ctx["vol1"]
    vol1_ma = ctx["vol1_ma"]
    vol_strong = ctx["vol_strong"]
    below_middle = ctx["below_middle"]

    # Read persisted breakdown_level with fallback: first try stored field, then watch_level, then current support
    breakdown_level = safe_float(
        breakdown_active.get("breakdown_level"),
        safe_float(breakdown_active.get("watch_level"), support)
    )
    stop = safe_float(breakdown_active.get("breakdown_stop"), breakdown_level + atr_ref * 0.4)
    stage = str(breakdown_active.get("stage") or breakdown_active.get("breakdown_stage") or "watch")
    attempts = int(breakdown_active.get("attempt_count", attempts_for(full_active, "breakdown")) or 1)

    seller_gone = vol1_ma > 0 and vol1 < vol1_ma * 0.7
    fake_breakdown = price > breakdown_level + atr_ref * float(rocket_cfg.get("retest_tolerance_atr_mult", 0.25))
    bullish_engulf = safe_float(last.get("close")) > safe_float(prev.get("high")) and ctx["candle_up"]
    failed_lower_high = stage == "probe" and safe_float(last.get("high")) > safe_float(prev.get("high")) and ctx["candle_up"]
    no_reaction = int(breakdown_active.get("age_candles", 0)) >= int(rocket_cfg.get("cancel_after_candles", 5))

    if fake_breakdown or seller_gone or bullish_engulf or failed_lower_high or no_reaction:
        levels["watch_level"] = round_price(breakdown_level)
        levels["invalidation_level"] = round_price(stop)
        res.update({"rocket_mode": True, "rocket_stage": "breakdown_cancel", "attempt_count": attempts})
        reason = "price reclaimed breakdown level" if fake_breakdown else ("seller volume gone" if seller_gone else ("bullish engulfed breakdown" if bullish_engulf else ("failed lower high" if failed_lower_high else "no follow-through")))
        set_event(res, "BREAKDOWN_CANCEL", "WAIT", 45, "breakdown_cancel", [reason], "BREAKDOWN cancelled: fake breakdown risk; do not chase.", reason)
        return True

    if stage == "probe":
        if not rocket_cfg.get("breakdown_confirm_enabled", False):
            return False
        held = price <= breakdown_level and safe_float(last.get("high")) <= breakdown_level + atr_ref * float(rocket_cfg.get("retest_tolerance_atr_mult", 0.25))
        lower_high = safe_float(last.get("high")) <= safe_float(prev.get("high"))
        moving_lower = safe_float(last.get("close")) < safe_float(prev.get("close"))
        seller_present = vol1_ma <= 0 or vol1 >= vol1_ma * 0.75
        if held and lower_high and moving_lower and seller_present and below_middle:
            levels["watch_level"] = round_price(breakdown_level)
            levels["invalidation_level"] = round_price(stop)
            plan = build_trade_plan("BREAKDOWN_CONFIRM", price, support, breakdown_level, atr_ref, levels)
            res.update({
                "rocket_mode": True, "rocket_stage": "breakdown_confirmed", "attempt_count": attempts,
                "breakdown_entry": breakdown_active.get("breakdown_entry"), "breakdown_stop": round_price(stop),
                "breakdown_target_1": plan["take_1"], "breakdown_target_2": plan["take_2"],
                "rocket_warning": "downside momentum entry; fake breakdown risk; do not chase",
                "trade_plan": plan,
            })
            set_event(res, "BREAKDOWN_CONFIRM", "SHORT", 66 if vol_strong else 58, "breakdown_confirmed",
                ["breakdown level held", "lower high on 1m", "price moving lower", "seller volume present"],
                "BREAKDOWN confirmed, but signal-only dry_run; no order will be placed.")
            return True
    else:
        # Если PROBE отключён, но CONFIRM включён — идём напрямую в confirm check
        probe_disabled = not rocket_cfg.get("breakdown_probe_enabled", True)
        confirm_enabled = rocket_cfg.get("breakdown_confirm_enabled", False)
        can_probe = not probe_disabled
        can_direct_confirm = probe_disabled and confirm_enabled

        if not can_probe and not can_direct_confirm:
            return False

        # Original probe logic
        breakdown_close = price < breakdown_level
        sell_vol = vol1_ma <= 0 or vol1 > vol1_ma * float(rocket_cfg.get("breakdown_volume_spike_mult", 2.0))
        did_not_reclaim = safe_float(last.get("high")) <= breakdown_level + atr_ref * 0.1
        too_far = price < breakdown_level - atr_ref * float(rocket_cfg.get("max_probe_distance_from_breakout_atr", 0.5))
        stop = breakdown_level + atr_ref * 0.35
        target = price - atr_ref * 2.0
        rr = rr_short(price, stop, target)
        if too_far:
            set_event(res, "WAIT", "WAIT", 35, "late_breakdown_rejected", ["far below breakdown"],
                "late breakdown entry: move already happened; do not chase far below breakdown level.")
            return True
        elif can_probe and breakdown_close and sell_vol and did_not_reclaim and rr >= float(rocket_cfg.get("min_risk_reward", 1.2)):
            levels["watch_level"] = round_price(breakdown_level)
            levels["invalidation_level"] = round_price(stop)
            plan = build_trade_plan("BREAKDOWN_PROBE", price, support, breakdown_level, atr_ref, levels)
            res.update({
                "rocket_mode": True, "rocket_stage": "breakdown_probe", "attempt_count": attempts,
                "breakdown_entry": round_price(price), "breakdown_stop": round_price(stop),
                "breakdown_target_1": plan["take_1"], "breakdown_target_2": plan["take_2"],
                "rocket_warning": "downside momentum entry; fake breakdown risk; do not chase far below breakdown level",
                "trade_plan": plan,
            })
            set_event(res, "BREAKDOWN_PROBE", "SHORT_PROBE", 58, "breakdown_probe",
                ["1m close below breakdown", "selling volume above average", "level did not instantly reclaim", "size 25%"],
                "Downside momentum entry; probe only 25%; do not chase.")
            return True
        elif can_direct_confirm and below_middle and sell_vol and ctx.get("market_state") not in ("range_or_uncertain",):
            # Direct-to-confirm path from watch stage (probe disabled, confirm enabled)
            lower_high = safe_float(last.get("high")) <= safe_float(prev.get("high"))
            if breakdown_close and lower_high and did_not_reclaim and rr >= float(rocket_cfg.get("min_risk_reward", 1.2)):
                levels["watch_level"] = round_price(breakdown_level)
                levels["invalidation_level"] = round_price(stop)
                plan = build_trade_plan("BREAKDOWN_CONFIRM", price, support, breakdown_level, atr_ref, levels)
                res.update({
                    "rocket_mode": True, "rocket_stage": "breakdown_confirmed", "attempt_count": attempts,
                    "breakdown_entry": round_price(price), "breakdown_stop": round_price(stop),
                    "breakdown_target_1": plan["take_1"], "breakdown_target_2": plan["take_2"],
                    "rocket_warning": "downside momentum entry; fake breakdown risk; do not chase",
                    "trade_plan": plan,
                })
                set_event(res, "BREAKDOWN_CONFIRM", "SHORT", 66 if vol_strong else 58, "breakdown_confirmed",
                    ["breakdown level held", "lower high on 1m", "price moving lower", "seller volume present"],
                    "BREAKDOWN confirmed, but signal-only dry_run; no order will be placed.")
                return True

    return False


def _knife_watch_new(res: Dict[str, Any], levels: Dict[str, Any], ctx: Dict[str, Any], active: Optional[Dict[str, Any]]) -> bool:
    """Fresh KNIFE_WATCH detection. Returns True if event set."""
    knife_cfg = ctx["knife_cfg"]
    price = ctx["price"]
    atr_ref = ctx["atr_ref"]
    local_low = ctx["local_low"]
    prev = ctx["prev"]

    # Adaptive kill-switch: if 3+ consecutive KNIFE losses, block new KNIFE_WATCH
    if not knife_cfg.get("ignore_consecutive_losses_for_tests", False) and _knife_consecutive_losses() >= 3:
        return False

    max_attempts = int(knife_cfg.get("max_attempts_per_symbol", 2))
    knife_watch = (
        ctx["rsi5"] is not None and ctx["rsi5"] < float(knife_cfg.get("rsi_5m_extreme", 25))
        and ctx["near_lower"]
        and ctx["range5_big_knife"]
        and ctx["vol5_knife"]
        and ctx["far_below_middle"]
        and attempts_for(active, "knife") < max_attempts
    )
    if knife_watch:
        levels["watch_level"] = round_price(local_low)
        levels["reclaim_level"] = round_price(max(price + atr_ref * 0.2, safe_float(prev.get("high"))))
        levels["invalidation_level"] = round_price(local_low - atr_ref * 0.2)
        res.update({"knife_mode": True, "knife_stage": "watch", "attempt_count": attempts_for(active, "knife") + 1, "knife_warning": "high-risk knife catch; wait buyer reaction; do not average down"})
        set_event(res, "KNIFE_WATCH", "WAIT", 45, "knife_watch", ["strong selloff", "extreme 5m RSI", "lower Bollinger", "volume spike", "wait buyer reaction"], "High-risk knife catch; wait buyer reaction; probe only after local low and bullish 1m reaction; do not average down.")
        return True
    return False


def _breakdown_watch_new(res: Dict[str, Any], levels: Dict[str, Any], ctx: Dict[str, Any], active: Optional[Dict[str, Any]]) -> bool:
    """Fresh BREAKDOWN_WATCH detection. Returns True if event set."""
    # Block BREAKDOWN in range_or_uncertain market state
    if ctx.get("market_state") in ("range_or_uncertain",):
        return False
    rocket_cfg = ctx["rocket_cfg"]
    price = ctx["price"]
    atr_ref = ctx["atr_ref"]
    support = ctx["support"]
    local_low_20 = ctx["local_low_20"]

    max_attempts = int(rocket_cfg.get("max_attempts_per_symbol", 2))
    breakdown_level = min(support, local_low_20)
    close_to_breakdown = abs(price - breakdown_level) <= atr_ref * float(rocket_cfg.get("max_probe_distance_from_breakout_atr", 0.5)) or price <= support + atr_ref * 0.25
    # Relaxed rsi_falling: either strictly falling OR RSI already low/stabilized
    rsi_falling = (ctx["rsi1"] is None or ctx["rsi1_prev"] is None or ctx["rsi1"] <= ctx["rsi1_prev"]) and (ctx["rsi5"] is None or ctx["rsi5_prev"] is None or ctx["rsi5"] <= ctx["rsi5_prev"])
    rsi_stabilized_low = (ctx["rsi5"] is not None and ctx["rsi5"] < 30) or (ctx["rsi1"] is not None and ctx["rsi1"] < 35)
    rsi_ok = rsi_falling or rsi_stabilized_low
    too_far_down = price < breakdown_level - atr_ref * float(rocket_cfg.get("max_probe_distance_from_breakout_atr", 0.5))
    effective_breakdown_level = breakdown_level if close_to_breakdown else price
    momentum_breakdown = ctx["momentum_down_pct"] >= ctx["breakdown_min_pct"] and price < safe_float(ctx["momentum_ref_price"], price) and rsi_ok
    # Smooth red5 gate: OR price below 5m open (bearish intent even if candle not closed red)
    bearish_candle = ctx["red5"] or price < safe_float(ctx["last5"].get("open"), price)
    # Separate bearish volume multiplier
    bdv_mult = float(rocket_cfg.get("breakdown_volume_spike_mult", 2.0))
    breakdown_vol5 = ctx["vol5_ma"] > 0 and ctx["vol5"] > ctx["vol5_ma"] * bdv_mult
    breakdown_watch = bearish_candle and (ctx["range5_big_rocket"] or momentum_breakdown) and (breakdown_vol5 or ctx["momentum_down_pct"] >= ctx["breakdown_trigger_pct"]) and ctx["below_middle"] and rsi_ok and (close_to_breakdown or momentum_breakdown) and not (too_far_down and not momentum_breakdown) and attempts_for(active, "breakdown") < max_attempts

    if too_far_down and not momentum_breakdown and bearish_candle and ctx["below_middle"] and (breakdown_vol5 or ctx["momentum_down_pct"] >= ctx["breakdown_trigger_pct"]):
        set_event(res, "WAIT", "WAIT", 35, "late_breakdown_rejected", ["far below breakdown"], "late breakdown entry: move already happened; do not chase far below breakdown level.")
        return True
    elif breakdown_watch:
        levels["watch_level"] = round_price(effective_breakdown_level)
        levels["invalidation_level"] = round_price(effective_breakdown_level + atr_ref * 0.35)
        res.update({"rocket_mode": True, "rocket_stage": "breakdown_watch", "attempt_count": attempts_for(active, "breakdown") + 1, "rocket_warning": "downside momentum entry; fake breakdown risk; do not chase"})
        set_event(res, "BREAKDOWN_WATCH", "WAIT", 50, "breakdown_watch", [f"downside momentum {ctx['momentum_down_pct']:.2f}%/{ctx['momentum_window']}s", "price below 5m middle BB", "RSI falling"], "BREAKDOWN watch: downside momentum; wait breakdown/retest confirmation.")
        return True
    return False


def _rocket_watch_new(res: Dict[str, Any], levels: Dict[str, Any], ctx: Dict[str, Any], active: Optional[Dict[str, Any]]) -> bool:
    """Fresh ROCKET_WATCH detection. Returns True if event set."""
    rocket_cfg = ctx["rocket_cfg"]
    price = ctx["price"]
    atr_ref = ctx["atr_ref"]
    resistance = ctx["resistance"]

    max_attempts = int(rocket_cfg.get("max_attempts_per_symbol", 2))
    breakout_level = safe_float(levels.get("breakout_level"), resistance)
    close_to_breakout = abs(price - breakout_level) <= atr_ref * float(rocket_cfg.get("max_probe_distance_from_breakout_atr", 0.5)) or price >= resistance - atr_ref * 0.25
    rsi_rising = (ctx["rsi1"] is None or ctx["rsi1_prev"] is None or ctx["rsi1"] >= ctx["rsi1_prev"]) and (ctx["rsi5"] is None or ctx["rsi5_prev"] is None or ctx["rsi5"] >= ctx["rsi5_prev"])
    too_far = price > breakout_level + atr_ref * float(rocket_cfg.get("max_probe_distance_from_breakout_atr", 0.5))
    momentum_rocket = ctx["momentum_up_pct"] >= ctx["momentum_min_pct"] and price > safe_float(ctx["momentum_ref_price"], price) and rsi_rising and (ctx["rsi1"] is None or ctx["rsi1"] <= ctx["momentum_max_rsi"])
    effective_breakout_level = breakout_level if close_to_breakout else price
    rocket_watch = ctx["green5"] and (ctx["range5_big_rocket"] or momentum_rocket) and (ctx["vol5_rocket"] or ctx["momentum_up_pct"] >= ctx["momentum_trigger_pct"]) and ctx["above_middle"] and rsi_rising and (close_to_breakout or momentum_rocket) and not (too_far and not momentum_rocket) and attempts_for(active, "rocket") < max_attempts

    if too_far and ctx["green5"] and ctx["above_middle"] and (ctx["vol5_rocket"] or ctx["momentum_up_pct"] >= ctx["momentum_trigger_pct"]):
        set_event(res, "WAIT", "WAIT", 35, "late_rocket_rejected", ["far above breakout"], "late rocket entry: move already happened; overbought can persist during breakout; do not chase far above breakout level.")
        return True
    elif rocket_watch:
        levels["watch_level"] = round_price(effective_breakout_level)
        levels["breakout_level"] = round_price(effective_breakout_level)
        levels["retest_level"] = round_price(resistance if close_to_breakout else price)
        levels["invalidation_level"] = round_price(effective_breakout_level - atr_ref * 0.35)
        res.update({"rocket_mode": True, "rocket_stage": "watch", "attempt_count": attempts_for(active, "rocket") + 1, "rocket_warning": "momentum entry; fake breakout risk; overbought can persist during breakout"})
        rocket_reasons = ["breakout attempt with volume" if close_to_breakout else f"momentum inside range {ctx['momentum_up_pct']:.2f}%/{ctx['momentum_window']}s", "5m candle green", "price above 5m middle BB", "RSI rising"]
        set_event(res, "ROCKET_WATCH", "WAIT", 50, "rocket_watch", rocket_reasons, "ROCKET watch: upside momentum; high RSI can persist, wait breakout/retest confirmation.")
        return True
    return False


def build_ctx(
    snapshot: Dict[str, Any],
    cfg: Dict[str, Any],
    price: float,
    support: float,
    resistance: float,
    atr_ref: float,
    atr1: float,
    atr5: float,
    last: Dict[str, float],
    prev: Dict[str, float],
    last5: Dict[str, float],
    prev5: Dict[str, float],
    vol1: float,
    vol1_ma: float,
    vol5: float,
    vol5_ma: float,
    vol_strong: bool,
    local_low: float,
    local_high: float,
    local_low_20: float,
    local_high_20: float,
    rsi1: Optional[float],
    rsi5: Optional[float],
    rsi1_prev: Optional[float],
    rsi5_prev: Optional[float],
    middle: Optional[float],
    lower: Optional[float],
    upper: Optional[float],
    momentum: Dict[str, Any],
    knife_cfg: Dict[str, Any],
    rocket_cfg: Dict[str, Any],
    market_state: str = "",
) -> Dict[str, Any]:
    """Precompute all booleans and derived values needed by strategy mode functions."""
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
    red5 = safe_float(last5.get("close")) < safe_float(last5.get("open"))
    range5_big_knife = candle_range(last5) > max(atr5, atr_ref) * float(knife_cfg.get("impulse_atr_mult", 1.5))
    range5_big_rocket = candle_range(last5) > max(atr5, atr_ref) * float(rocket_cfg.get("impulse_atr_mult", 1.2))
    vol5_knife = vol5_ma > 0 and vol5 > vol5_ma * float(knife_cfg.get("volume_spike_mult", 1.8))
    vol5_rocket = vol5_ma > 0 and vol5 > vol5_ma * float(rocket_cfg.get("volume_spike_mult", 1.5))

    momentum_lookback = float(rocket_cfg.get("momentum_lookback_seconds", 300))
    momentum_min_pct = float(rocket_cfg.get("momentum_min_move_percent", 0.35))
    momentum_trigger_pct = float(rocket_cfg.get("momentum_trigger_move_percent", 0.45))
    momentum_max_rsi = float(rocket_cfg.get("momentum_max_1m_rsi", 92))
    breakdown_min_pct = float(rocket_cfg.get("breakdown_min_move_percent", momentum_min_pct))
    breakdown_trigger_pct = float(rocket_cfg.get("breakdown_trigger_move_percent", momentum_trigger_pct))
    momentum_up_pct = safe_float(momentum.get("up_pct"), 0.0)
    momentum_down_pct = safe_float(momentum.get("down_pct"), 0.0)
    momentum_window = int(safe_float(momentum.get("window_seconds"), momentum_lookback))
    momentum_ref_price = safe_float(momentum.get("ref_price"), price)

    return {
        "cfg": cfg,
        "knife_cfg": knife_cfg,
        "rocket_cfg": rocket_cfg,
        "price": price,
        "support": support,
        "resistance": resistance,
        "atr_ref": atr_ref,
        "atr1": atr1,
        "atr5": atr5,
        "rsi1": rsi1,
        "rsi5": rsi5,
        "rsi1_prev": rsi1_prev,
        "rsi5_prev": rsi5_prev,
        "local_low": local_low,
        "local_high": local_high,
        "local_low_20": local_low_20,
        "local_high_20": local_high_20,
        "last": last,
        "prev": prev,
        "last5": last5,
        "prev5": prev5,
        "vol1": vol1,
        "vol1_ma": vol1_ma,
        "vol5": vol5,
        "vol5_ma": vol5_ma,
        "vol_strong": vol_strong,
        "middle": middle,
        "lower": lower,
        "upper": upper,
        # Booleans
        "near_support": near_support,
        "near_resistance": near_resistance,
        "near_lower": near_lower,
        "near_upper": near_upper,
        "below_middle": below_middle,
        "above_middle": above_middle,
        "far_below_middle": far_below_middle,
        "candle_down": candle_down,
        "candle_up": candle_up,
        "impulse_down": impulse_down,
        "impulse_up": impulse_up,
        "primary_bounce": primary_bounce,
        "primary_rejection": primary_rejection,
        "bullish_confirm": bullish_confirm,
        "bearish_confirm": bearish_confirm,
        "green5": green5,
        "red5": red5,
        "range5_big_knife": range5_big_knife,
        "range5_big_rocket": range5_big_rocket,
        "vol5_knife": vol5_knife,
        "vol5_rocket": vol5_rocket,
        # Momentum
        "momentum_lookback": momentum_lookback,
        "momentum_min_pct": momentum_min_pct,
        "momentum_trigger_pct": momentum_trigger_pct,
        "momentum_max_rsi": momentum_max_rsi,
        "breakdown_min_pct": breakdown_min_pct,
        "breakdown_trigger_pct": breakdown_trigger_pct,
        "momentum": momentum,
        "momentum_up_pct": momentum_up_pct,
        "momentum_down_pct": momentum_down_pct,
        "momentum_window": momentum_window,
        "momentum_ref_price": momentum_ref_price,
        "market_state": market_state,
    }


def run_strategy_modes(res: Dict[str, Any], levels: Dict[str, Any], ctx: Dict[str, Any], active: Optional[Dict[str, Any]]) -> None:
    """Run all strategy mode handlers in priority order.
    Each handler sets res['event'] if it matches; subsequent handlers skip if event != 'WAIT'.
    """
    # 1) Active KNIFE
    knife_active = active_bucket(active, "knife")
    if ctx["knife_cfg"].get("enabled", True) and knife_active and res["event"] == "WAIT":
        _knife_pending(res, levels, ctx, knife_active, active)

    # 2) Active ROCKET
    rocket_active = active_bucket(active, "rocket")
    if res["event"] == "WAIT" and ctx["rocket_cfg"].get("enabled", True) and rocket_active:
        _rocket_pending(res, levels, ctx, rocket_active, active)

    # 2b) Active BREAKDOWN
    breakdown_active = active_bucket(active, "breakdown")
    if res["event"] == "WAIT" and ctx["rocket_cfg"].get("enabled", True) and breakdown_active:
        _breakdown_pending(res, levels, ctx, breakdown_active, active)

    # 3) Fresh KNIFE_WATCH
    if res["event"] == "WAIT" and ctx["knife_cfg"].get("enabled", True):
        _knife_watch_new(res, levels, ctx, active)

    # 3b) Fresh BREAKDOWN_WATCH
    if res["event"] == "WAIT" and ctx["rocket_cfg"].get("enabled", True):
        _breakdown_watch_new(res, levels, ctx, active)

    # 4) Fresh ROCKET_WATCH
    if res["event"] == "WAIT" and ctx["rocket_cfg"].get("enabled", True):
        _rocket_watch_new(res, levels, ctx, active)
