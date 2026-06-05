"""Position tracker for dry_run signal monitor.

Tracks manually registered paper positions (via Telegram inline keyboard callback)
and checks SL/TP vs. live price. No real orders are placed.

State file: {STATE}/positions.json
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class PositionTracker:
    """Minimal paper-position tracker for dry_run mode.

    Usage:
        tracker = PositionTracker(STATE)
        if tracker.is_active("TONUSDT"):
            ...
        alerts = tracker.check_price("TONUSDT", current_price)
    """

    def __init__(self, state_dir: Path) -> None:
        self._path = Path(state_dir) / "positions.json"
        self._positions: Dict[str, Any] = self._load()

    # ── persistence ──────────────────────────────────────────────────────────

    def _load(self) -> Dict[str, Any]:
        if not self._path.exists():
            return {}
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _save(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.write_text(json.dumps(self._positions, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    # ── public API ───────────────────────────────────────────────────────────

    def is_active(self, symbol: str) -> bool:
        """Return True if there is an open paper position for symbol."""
        pos = self._positions.get(symbol)
        return bool(pos and pos.get("status") == "open")

    def all_active(self) -> Dict[str, Any]:
        """Return dict of all open positions keyed by symbol."""
        return {sym: pos for sym, pos in self._positions.items() if pos.get("status") == "open"}

    def open_position(
        self,
        symbol: str,
        side: str,
        entry: float,
        stop: float,
        take_1: Optional[float],
        take_2: Optional[float],
        signal_id: str = "",
    ) -> None:
        """Register an open paper position."""
        self._positions[symbol] = {
            "symbol": symbol,
            "side": side.upper(),
            "entry": float(entry),
            "stop": float(stop),
            "take_1": float(take_1) if take_1 is not None else None,
            "take_2": float(take_2) if take_2 is not None else None,
            "signal_id": signal_id,
            "opened_at": _now_iso(),
            "opened_ts": time.time(),
            "status": "open",
            "sl_hit": False,
            "tp1_hit": False,
            "tp2_hit": False,
        }
        self._save()

    def close_position(self, symbol: str, reason: str = "manual") -> None:
        """Close an open position."""
        pos = self._positions.get(symbol)
        if pos:
            pos["status"] = "closed"
            pos["closed_at"] = _now_iso()
            pos["close_reason"] = reason
            self._save()

    def check_price(self, symbol: str, price: float) -> List[Dict[str, Any]]:
        """Check SL/TP hits for an open position.

        Returns list of alert dicts (empty if no hit). Closes position on SL or TP2 hit.
        """
        alerts: List[Dict[str, Any]] = []
        pos = self._positions.get(symbol)
        if not pos or pos.get("status") != "open":
            return alerts

        side = pos["side"]
        entry = float(pos["entry"])
        stop = float(pos["stop"])
        take_1 = pos.get("take_1")
        take_2 = pos.get("take_2")

        def _alert(kind: str, msg: str) -> Dict[str, Any]:
            return {
                "symbol": symbol,
                "kind": kind,
                "price": price,
                "entry": entry,
                "side": side,
                "message": msg,
                "timestamp": _now_iso(),
            }

        if side == "LONG":
            if price <= stop:
                alerts.append(_alert("SL_HIT", f"🔴 {symbol} SL hit @ {price:.6g} (entry {entry:.6g})"))
                self.close_position(symbol, "sl")
            elif take_2 is not None and price >= float(take_2) and not pos.get("tp2_hit"):
                pos["tp2_hit"] = True
                alerts.append(_alert("TP2_HIT", f"✅ {symbol} TP2 hit @ {price:.6g}"))
                self.close_position(symbol, "tp2")
                self._save()
            elif take_1 is not None and price >= float(take_1) and not pos.get("tp1_hit"):
                pos["tp1_hit"] = True
                alerts.append(_alert("TP1_HIT", f"⚡ {symbol} TP1 hit @ {price:.6g} — move SL to entry"))
                self._save()
        else:  # SHORT
            if price >= stop:
                alerts.append(_alert("SL_HIT", f"🔴 {symbol} SL hit @ {price:.6g} (entry {entry:.6g})"))
                self.close_position(symbol, "sl")
            elif take_2 is not None and price <= float(take_2) and not pos.get("tp2_hit"):
                pos["tp2_hit"] = True
                alerts.append(_alert("TP2_HIT", f"✅ {symbol} TP2 hit @ {price:.6g}"))
                self.close_position(symbol, "tp2")
                self._save()
            elif take_1 is not None and price <= float(take_1) and not pos.get("tp1_hit"):
                pos["tp1_hit"] = True
                alerts.append(_alert("TP1_HIT", f"⚡ {symbol} TP1 hit @ {price:.6g} — move SL to entry"))
                self._save()

        return alerts

    def keyboard(self, symbol: str) -> Dict[str, Any]:
        """Return Telegram inline keyboard for TRIGGER confirmation.

        Buttons: [✅ Entered] [❌ Skip]
        Pressing 'Entered' would call open_position via a webhook handler (not implemented here).
        """
        return {
            "inline_keyboard": [
                [
                    {"text": "✅ Вошёл (paper)", "callback_data": f"entered:{symbol}"},
                    {"text": "❌ Пропустить", "callback_data": f"skip:{symbol}"},
                ]
            ]
        }

    def format_position(self, symbol: str) -> str:
        """Format current position as text for monitoring."""
        pos = self._positions.get(symbol)
        if not pos or pos.get("status") != "open":
            return f"{symbol}: no active position"
        side = pos["side"]
        entry = pos["entry"]
        stop = pos["stop"]
        tp1 = pos.get("take_1", "-")
        tp2 = pos.get("take_2", "-")
        opened = pos.get("opened_at", "-")
        return (
            f"{symbol} [{side}] entry={entry} stop={stop} "
            f"TP1={tp1} TP2={tp2} opened={opened}"
        )
