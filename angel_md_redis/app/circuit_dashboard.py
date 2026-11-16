"""
Module 16/17 — dashboard side of the Circuit Breaker (Redis reads + the two operator writes).

Reads  md:circuit:state / md:circuit:latest / md:circuit:events / md:alerts / md:control:kill_switch.
Writes (only on an explicit operator action):
  kill      md:control:kill_switch = "1" AT ONCE (entries blocked even if the breaker worker is down),
            md:circuit:commands KILL {who, why} (the breaker latches EMERGENCY_STOP, cancels / reconciles /
            applies the emergency policy) and an md:alerts URGENT entry.
  recover   md:circuit:commands RECOVER {who, why}: the breaker runs the recovery checks and only
            returns to ARMED if every check passes. Requires who + why, the CB_OPERATORS list when set,
            and the CB_RESET_PIN when set (the PIN is checked here and never written to Redis).
"""

from __future__ import annotations

import hmac
import json
import os
from typing import Any, Dict, List, Optional, Tuple

from app import circuit_breaker as C

STATE_KEY = os.getenv("CB_STATE_KEY", "md:circuit:state")
LATEST_KEY = os.getenv("CB_LATEST_KEY", "md:circuit:latest")
EVENTS_STREAM = os.getenv("STREAM_CIRCUIT_EVENTS", "md:circuit:events")
COMMANDS_STREAM = os.getenv("STREAM_CIRCUIT_COMMANDS", "md:circuit:commands")
ALERTS_STREAM = os.getenv("STREAM_ALERTS", "md:alerts")
KILL_SWITCH_KEY = os.getenv("KILL_SWITCH_KEY", "md:control:kill_switch")
KILL_REASON_KEY = KILL_SWITCH_KEY + ":reason"
KILL_BY_BREAKER_KEY = "md:circuit:kill_by_breaker"


def _json(r, key: str) -> Optional[dict]:
    try:
        raw = r.get(key)
        d = json.loads(raw) if raw else None
    except Exception:
        return None
    return d if isinstance(d, dict) else None


def _tail(r, stream: str, n: int) -> List[Dict[str, Any]]:
    try:
        rows = r.xrevrange(stream, count=n) or []
    except Exception:
        return []
    out = []
    for mid, f in rows:
        d = dict(f)
        d["_id"] = mid
        out.append(d)
    return out


def circuit_overview(r, n: int = 20) -> Dict[str, Any]:
    st = _json(r, STATE_KEY) or {}
    latest = _json(r, LATEST_KEY) or {}
    state = str(st.get("state") or latest.get("state") or C.ARMED)
    ks = str(r.get(KILL_SWITCH_KEY) or "")
    return {
        "state": state,
        "legacy_state": C.legacy_state(state),
        "blocks_entries": C.blocks_entries(state, bool(st.get("entry_block"))),
        "severity": st.get("severity") or "",
        "reason": st.get("reason") or "",
        "since_ms": st.get("since_ms") or 0,
        "manual": st.get("manual") or {},
        "kill_switch": {"key": KILL_SWITCH_KEY, "on": ks.strip() == "1", "reason": str(r.get(KILL_REASON_KEY) or "")},
        "latest": latest,
        "events": _tail(r, EVENTS_STREAM, n),
        "alerts": _tail(r, ALERTS_STREAM, n),
    }


def validate_operator(who: str, why: str, pin: str = "", need_pin: bool = False) -> Optional[str]:
    """None = OK, else why the request is refused (who / why required; operator list; reset PIN)."""
    cfg_ops = tuple(o.strip().lower() for o in os.getenv("CB_OPERATORS", "").split(",") if o.strip())
    err = C.authorised(C.CircuitConfig(operators=cfg_ops), who, why)
    if err:
        return err
    want = os.getenv("CB_RESET_PIN", "")
    if need_pin and want and not hmac.compare_digest(str(pin or ""), want):
        return "PIN_INVALID"
    return None


def request_kill(r, who: str, why: str, now_ms: int) -> Tuple[bool, str]:
    """Manual kill: block entries now, then let the breaker latch + handle it. Any named operator may kill."""
    if not str(who or "").strip() or not str(why or "").strip():
        return False, "WHO_AND_WHY_REQUIRED"
    if str(r.get(KILL_SWITCH_KEY) or "").strip() != "1":
        r.set(KILL_BY_BREAKER_KEY, "1")            # so an authorised recovery may release it
    r.set(KILL_SWITCH_KEY, "1")
    r.set(KILL_REASON_KEY, f"manual_kill:{who}:{why}"[:300])
    r.xadd(COMMANDS_STREAM, {"cmd": "KILL", "who": who, "why": why, "ts_ms": str(now_ms), "source": "dashboard"},
           maxlen=20000, approximate=True)
    r.xadd(ALERTS_STREAM, {"source": "dashboard", "level": "URGENT", "code": "MANUAL_KILL", "state": C.EMERGENCY_STOP,
                           "message": why[:500], "who": who, "trade_id": "", "ts_ms": str(now_ms)},
           maxlen=20000, approximate=True)
    return True, "KILL sent — entries blocked; breaker latches EMERGENCY_STOP"


def request_recovery(r, who: str, why: str, pin: str, now_ms: int) -> Tuple[bool, str]:
    err = validate_operator(who, why, pin, need_pin=True)
    if err:
        return False, err
    r.xadd(COMMANDS_STREAM, {"cmd": "RECOVER", "who": who, "why": why, "ts_ms": str(now_ms), "source": "dashboard"},
           maxlen=20000, approximate=True)
    return True, "RECOVER sent — the breaker runs the recovery checks on its next cycle"
