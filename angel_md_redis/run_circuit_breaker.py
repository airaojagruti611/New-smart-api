"""
run_circuit_breaker.py
──────────────────────
Module 16/17 — Circuit Breaker / Kill Switch, Redis wiring (logic: app/circuit_breaker.py,
app/circuit_faults.py, app/circuit_reconcile.py).

Observer of the pipeline (no consumer groups, nothing is acked):
  md:position:open:*             open journal positions
  md:journal:daily:{IST date}    realized PnL today (already net of charges)
  md:journal:closed:{trade_id}   closed-trade records (entries / consecutive losses / closed contracts)
  md:exec:state:* / md:exec:exit_state:*   executor entry / exit state machines
  md:exec (window)               COMMAND / ORDER_PLACED / ORDER_REJECTED events
  md:icare (window)              APPROVED commands (watchdog)
  CB_FEED_STREAMS                market feed freshness / invalid prices / clock skew (default md:ticks:eq,md:ticks:opt)
  CB_EXIT_ENGINE_PREFIX          exit-engine state per open position (default md:tsl:state:, updated_ms)
  CB_HEARTBEAT_KEYS / CB_HEARTBEAT_STREAMS   other workers (stale worker detection)
  md:circuit:commands            operator commands {cmd: KILL | RECOVER, who, why} (dashboard / CLI)
  broker                         live: SmartAPI orderBook + position (only EXEC_MODE=live + EXEC_LIVE_ENABLED=1);
                                 paper / shadow: the executor ledger (no independent broker)

Writes:
  md:circuit:state               JSON state (7 states + legacy_state) — persisted, a restart keeps a halt
  md:circuit:events              stream of TRIPPED / WARNING / RECONCILING / LOCKED / MANUAL_KILL / RESET / ... events
  md:circuit:latest              last evaluation (state, findings, pnl breakdown, limits, recon, checks) — health key
  md:alerts                      operator alert channel {source, level, code, state, message, who, ts_ms}
  md:control:kill_switch         "1" while the state blocks entries (same key ICARE, ranking and executor read);
                                 md:control:kill_switch:reason carries the reason. Released only if the breaker set it.
  md:exec:exit_request           ONLY when the emergency policy says EXIT and CB_EMERGENCY_EXIT=1 (default 0 =
                                 shadow: log + EMERGENCY_EXIT_SHADOW event only)

A halt never clears by itself. Authorised recovery:
    python run_circuit_breaker.py --reset --who NAME --why "checked broker, positions flat"
runs the recovery checks (orders, positions, data freshness, broker, risk budget, engines) and
returns to ARMED only if all pass. Manual kill:  --kill --who NAME --why TEXT.   Status: --status
"""

from __future__ import annotations

import datetime as dt
import json
import os
import sys
import time
from dataclasses import replace
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import redis

from app import circuit_breaker as C
from app import circuit_faults as F
from app import circuit_reconcile as R
from app.logging_setup import setup_logger
from app.option_pricing import IST

from app.config import REDIS_URL  # loads .env (password) like every other worker
STATE_KEY = os.getenv("CB_STATE_KEY", "md:circuit:state")
EVENTS_STREAM = os.getenv("STREAM_CIRCUIT_EVENTS", "md:circuit:events")
COMMANDS_STREAM = os.getenv("STREAM_CIRCUIT_COMMANDS", "md:circuit:commands")
CMD_LAST_KEY = COMMANDS_STREAM + ":last_id"
ALERTS_STREAM = os.getenv("STREAM_ALERTS", "md:alerts")
LATEST_KEY = os.getenv("CB_LATEST_KEY", "md:circuit:latest")
KILL_SWITCH_KEY = os.getenv("KILL_SWITCH_KEY", "md:control:kill_switch")
KILL_REASON_KEY = KILL_SWITCH_KEY + ":reason"
KILL_BY_BREAKER_KEY = "md:circuit:kill_by_breaker"
POSITION_OPEN_PREFIX = os.getenv("POSITION_OPEN_PREFIX", "md:position:open:")
JOURNAL_DAILY_PREFIX = os.getenv("JOURNAL_DAILY_PREFIX", "md:journal:daily:")
JOURNAL_CLOSED_PREFIX = os.getenv("JOURNAL_CLOSED_PREFIX", "md:journal:closed:")
EXEC_STATE_PREFIX = os.getenv("EXEC_STATE_PREFIX", "md:exec:state:")
EXIT_STATE_PREFIX = os.getenv("EXEC_EXIT_STATE_PREFIX", "md:exec:exit_state:")
EXEC_STREAM = os.getenv("STREAM_EXEC", "md:exec")
ICARE_STREAM = os.getenv("STREAM_ICARE", "md:icare")
EXIT_REQ_STREAM = os.getenv("STREAM_EXEC_EXIT_REQUEST", "md:exec:exit_request")
EXEC_MODE = os.getenv("EXEC_MODE", "shadow").lower()
EMERGENCY_EXIT = os.getenv("CB_EMERGENCY_EXIT", "0") == "1"
POLL_SEC = float(os.getenv("CB_POLL_SEC", "5"))
STREAM_WINDOW_SEC = float(os.getenv("CB_STREAM_WINDOW_SEC", "600"))
HEARTBEAT_KEYS = [k for k in os.getenv("CB_HEARTBEAT_KEYS", "md:account:latest").split(",") if k.strip()]
HEARTBEAT_STREAMS = [k for k in os.getenv("CB_HEARTBEAT_STREAMS", "").split(",") if k.strip()]
FEED_STREAMS = [k.strip() for k in os.getenv("CB_FEED_STREAMS", "md:ticks:eq,md:ticks:opt").split(",") if k.strip()]
TICK_SAMPLE = int(os.getenv("CB_TICK_SAMPLE", "200"))
EXIT_ENGINE_PREFIX = os.getenv("CB_EXIT_ENGINE_PREFIX", "md:tsl:state:")    # "" disables the check
RISK_HEARTBEAT_KEY = os.getenv("CB_RISK_HEARTBEAT_KEY", "md:icare:heartbeat")  # run_icare.py; "" disables
SECTORS_FILE = Path(os.getenv("CB_SECTORS_FILE", str(Path(__file__).resolve().parent / "sectors.json")))
MARKET_HOURS_ONLY = os.getenv("CB_MARKET_HOURS_ONLY", "1") == "1"   # feed / heartbeat / exit-engine checks 09:15-15:30 IST
MAXLEN = int(os.getenv("STREAM_MAXLEN_CIRCUIT", "20000"))
MAX_TICK_FAILURES = int(os.getenv("CB_MAX_TICK_FAILURES", "3"))

log = setup_logger("circuit_breaker")


def _load(r, key: str) -> Optional[dict]:
    raw = r.get(key)
    if not raw:
        return None
    try:
        d = json.loads(raw)
    except Exception:
        return None
    return d if isinstance(d, dict) else None


def _load_prefix(r, prefix: str) -> List[dict]:
    out = []
    for k in r.scan_iter(match=f"{prefix}*"):
        d = _load(r, k)
        if d:
            out.append(d)
    return out


def _id_ms(msg_id: str) -> int:
    try:
        return int(str(msg_id).split("-")[0])
    except ValueError:
        return 0


def ist_date(ms: int) -> str:
    return dt.datetime.fromtimestamp(ms / 1000.0, IST).date().isoformat()


def ist_day_start_ms(ms: int) -> int:
    d = dt.datetime.fromtimestamp(ms / 1000.0, IST)
    return int(d.replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000)


def market_open(now_ms: int) -> bool:
    t = dt.datetime.fromtimestamp(now_ms / 1000.0, IST)
    return t.weekday() < 5 and dt.time(9, 15) <= t.time() <= dt.time(15, 30)


def _flat(d: dict) -> Dict[str, str]:
    return {k: (json.dumps(v, separators=(",", ":"), default=str) if isinstance(v, (list, dict))
                else "" if v is None else str(v)) for k, v in d.items()}


def load_sectors(path: Path = SECTORS_FILE) -> Dict[str, str]:
    try:
        d = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    return {str(k).upper(): str(v) for k, v in d.items() if not str(k).startswith("_")}


class _FailedView:
    def __init__(self, err: str):
        self.err = err

    def snapshot(self, tags):
        return R.BrokerSnapshot(False, "angel", error=self.err)


def build_broker_view(mode: str):
    """Live only (EXEC_MODE=live + EXEC_LIVE_ENABLED=1): a read-only SmartAPI view. Else None (ledger)."""
    if mode != "live" or os.getenv("EXEC_LIVE_ENABLED", "0") != "1":
        return None
    try:
        from app.angel_auth import login
        smart, _auth, _feed = login()
        return R.AngelBrokerView(smart)
    except Exception as e:                       # cannot see the broker -> BROKER_UNAVAILABLE (halts)
        log.error("broker view login failed: %s", e)
        return _FailedView(f"BROKER_LOGIN_FAILED:{e}")


class CircuitRunner:
    def __init__(self, r, cfg: Optional[C.CircuitConfig] = None, exec_mode: str = EXEC_MODE,
                 emergency_exit: bool = EMERGENCY_EXIT, broker_view=None, sectors: Optional[Dict[str, str]] = None):
        self.r, self.cfg, self.mode, self.emergency_exit = r, cfg or C.CircuitConfig.from_env(), exec_mode, emergency_exit
        self.broker_view = broker_view
        self.sectors = load_sectors() if sectors is None else sectors
        self.prev_pnl: Optional[float] = None
        self.recon: Optional[R.ReconResult] = None
        self.recon_ms = 0
        self.cancel_alerted: Tuple[str, ...] = ()
        self.started_ms: Optional[int] = None       # first evaluation: latched feed / risk halts count from here

    # ── state persistence ──
    def load_state(self) -> C.BreakerState:
        raw = self.r.get(STATE_KEY)
        if not raw:
            return C.BreakerState()
        d = _load(self.r, STATE_KEY)
        if d is None:                                         # present but unreadable: do not trade
            return C.BreakerState(C.LOCKED, reason="STATE_UNREADABLE", origin=C.LOCKED)
        return C.BreakerState.from_dict(d)

    def save_state(self, st: C.BreakerState) -> None:
        self.r.set(STATE_KEY, json.dumps(st.to_dict(), separators=(",", ":"), default=str))

    def publish(self, ev: dict, now_ms: int, state: str = "") -> None:
        self.r.xadd(EVENTS_STREAM, _flat(dict(ev, ts_ms=now_ms, mode=self.mode)), maxlen=MAXLEN, approximate=True)
        al = C.alert_for(ev, state or str(ev.get("state") or ""), now_ms)
        if al:
            self.alert(al)

    def alert(self, al: Dict[str, str]) -> None:
        try:
            self.r.xadd(ALERTS_STREAM, dict(al, mode=self.mode), maxlen=MAXLEN, approximate=True)
        except Exception:
            log.exception("ALERT_WRITE_FAILED %s", al)
        lvl = al.get("level")
        (log.error if lvl in ("CRITICAL", "URGENT") else log.warning if lvl == "WARNING" else log.info)(
            "ALERT %s %s state=%s %s %s", lvl, al.get("code"), al.get("state"), al.get("message"), al.get("who") or "")

    def trip_kill_switch(self, st: C.BreakerState) -> None:
        if str(self.r.get(KILL_SWITCH_KEY) or "").strip() != "1":
            self.r.set(KILL_BY_BREAKER_KEY, "1")
        self.r.set(KILL_SWITCH_KEY, "1")
        self.r.set(KILL_REASON_KEY, f"circuit_breaker:{st.state}:{st.severity}:{st.reason}")

    def release_kill_switch(self) -> None:
        """Only undo a kill switch the breaker itself set (an operator's redis-cli SET stays)."""
        if self.r.get(KILL_BY_BREAKER_KEY) == "1":
            self.r.delete(KILL_SWITCH_KEY)
            self.r.delete(KILL_REASON_KEY)
        self.r.delete(KILL_BY_BREAKER_KEY)

    def sync_kill_switch(self, st: C.BreakerState) -> None:
        if C.blocks_entries(st.state, st.entry_block):
            self.trip_kill_switch(st)                          # idempotent; also restores a cleared key
        elif self.r.get(KILL_BY_BREAKER_KEY) == "1":
            self.release_kill_switch()

    def recover(self, now_ms: int) -> C.BreakerState:
        """Restart protection: a persisted halt re-asserts the kill switch and stays halted."""
        st = self.load_state()
        if C.is_halted(st.state):
            self.trip_kill_switch(st)
            self.publish({"event": "RESTART_STILL_HALTED", "state": st.state, "severity": st.severity,
                          "reason": st.reason}, now_ms, st.state)
            log.warning("RESTART breaker is %s (%s) — kill switch re-asserted; authorised --reset required",
                        st.state, st.reason)
        return st

    # ── operator commands ──
    def submit(self, cmd: str, who: str, why: str, now_ms: int) -> None:
        self.r.xadd(COMMANDS_STREAM, {"cmd": cmd, "who": who, "why": why, "ts_ms": str(now_ms)},
                    maxlen=MAXLEN, approximate=True)

    def _commands(self) -> List[tuple]:
        """Operator commands newer than the last one applied (each applied exactly once)."""
        last = self.r.get(CMD_LAST_KEY) or "0-0"

        def key(mid) -> Tuple[int, ...]:
            try:
                return tuple(int(x) for x in str(mid).split("-"))
            except ValueError:
                return (0, 0)
        try:
            msgs = self.r.xrange(COMMANDS_STREAM, min=last, max="+", count=100) or []
        except Exception:
            msgs = []
        return [m for m in msgs if key(m[0]) > key(last)]

    def apply_commands(self, st: C.BreakerState, now_ms: int) -> Tuple[C.BreakerState, List[dict]]:
        events: List[dict] = []
        for mid, f in self._commands():
            cmd, who, why = str(f.get("cmd") or "").upper(), str(f.get("who") or ""), str(f.get("why") or "")
            if cmd == "KILL":
                st, ev = C.manual_kill(st, who or "unknown", why or "manual kill", now_ms)
            elif cmd == "RECOVER":
                st, ev = C.request_recovery(st, who, why, now_ms, self.cfg)
            else:
                ev = {"event": "COMMAND_IGNORED", "cmd": cmd, "who": who}
            events.append(ev)
            self.r.set(CMD_LAST_KEY, mid)
        return st, events

    def manual_kill(self, now_ms: int, who: str, why: str) -> C.BreakerState:
        self.submit("KILL", who, why, now_ms)
        return self.tick(now_ms)

    def manual_reset(self, now_ms: int, who: str = "", why: str = "") -> C.BreakerState:
        """Authorised recovery request + one evaluation (checks run in the same tick)."""
        self.submit("RECOVER", who, why, now_ms)
        self.prev_pnl = None
        return self.tick(now_ms)

    # ── inputs ──
    def _window(self, stream: str, now_ms: int) -> List[tuple]:
        try:
            return self.r.xrange(stream, min=f"{int(now_ms - STREAM_WINDOW_SEC * 1000)}-0", max="+", count=5000) or []
        except Exception:
            return []

    def _stream_events(self, now_ms: int):
        commands, orders, rejects, raw, placed = [], [], [], [], []
        for mid, f in self._window(EXEC_STREAM, now_ms):
            ev, ts = f.get("event"), _id_ms(mid)
            raw.append(f)
            if ev == "COMMAND":
                commands.append({"tsym": f.get("tradingsymbol", ""), "ts_ms": ts})
            elif ev in ("ORDER_PLACED", "EXIT_ORDER_PLACED"):
                orders.append(ts)
                placed.append(f)
            elif ev in ("ORDER_REJECTED", "EXIT_ORDER_REJECTED"):
                rejects.append(ts)
        approvals = [{"tsym": f.get("tradingsymbol", ""), "ts_ms": _id_ms(mid)}
                     for mid, f in self._window(ICARE_STREAM, now_ms) if f.get("status") == "APPROVED"]
        return commands, orders, rejects, approvals, raw, placed

    def _heartbeats(self, now_ms: int) -> Dict[str, Optional[int]]:
        if MARKET_HOURS_ONLY and not market_open(now_ms):
            return {}
        out: Dict[str, Optional[int]] = {}
        for k in HEARTBEAT_KEYS:
            d = _load(self.r, k.strip())
            out[k.strip()] = int(float(d.get("ts_ms"))) if d and d.get("ts_ms") not in (None, "") else None
        for s in HEARTBEAT_STREAMS:
            out[s.strip()] = self._newest_ms(s.strip())
        return out

    def _newest_ms(self, stream: str) -> Optional[int]:
        try:
            last = self.r.xrevrange(stream, count=1)
        except Exception:
            last = []
        return _id_ms(last[0][0]) if last else None

    def _ticks(self) -> List[dict]:
        out = []
        for s in FEED_STREAMS:
            try:
                out += [f for _, f in reversed(self.r.xrevrange(s, count=TICK_SAMPLE) or [])]
            except Exception:
                pass
        return out

    def _server_ms(self) -> Optional[int]:
        try:
            sec, usec = self.r.time()
            return int(sec) * 1000 + int(usec) // 1000
        except Exception:
            return None

    def _fault_findings(self, now_ms: int, positions, exec_states, exit_states, raw_exec, placed) -> List[C.Finding]:
        is_open = market_open(now_ms) or not MARKET_HOURS_ONLY
        if self.started_ms is None:
            self.started_ms = now_ms
        ticks = self._ticks() if FEED_STREAMS else []
        out = F.check_feed(self.cfg, now_ms, {s: self._newest_ms(s) for s in FEED_STREAMS}, is_open,
                           watch_since_ms=self.started_ms)
        if RISK_HEARTBEAT_KEY:
            hb = _load(self.r, RISK_HEARTBEAT_KEY)
            hb_ms = int(float(hb["ts_ms"])) if hb and hb.get("ts_ms") not in (None, "") else None
            out += F.check_risk_engine(self.cfg, now_ms, hb_ms, is_open, watch_since_ms=self.started_ms)
        out += F.check_prices(ticks, positions)
        out += F.check_clock(self.cfg, now_ms, self._server_ms(), ticks)
        lot_sizes = {str(p.get("tradingsymbol")): C._f(p.get("lot_size")) for p in positions if p.get("lot_size")}
        for s in exec_states:
            cmd = s.get("command") or {}
            if cmd.get("tradingsymbol") and cmd.get("lot_size"):
                lot_sizes.setdefault(str(cmd["tradingsymbol"]), C._f(cmd.get("lot_size")))
        out += F.check_lots(positions, placed, lot_sizes)
        if EXIT_ENGINE_PREFIX:
            eng = {}
            for p in positions:
                tid = str(p.get("trade_id") or "")
                d = _load(self.r, f"{EXIT_ENGINE_PREFIX}{tid}") if tid else None
                eng[tid] = int(C._f(d.get("updated_ms"))) if d and d.get("updated_ms") else None
            out += F.check_exit_engine(self.cfg, now_ms, positions, eng, is_open)
        out += F.check_duplicates(raw_exec, exit_states, exec_states)
        return out

    def _closed_today(self, now_ms: int) -> List[dict]:
        start = ist_day_start_ms(now_ms)
        return [d for d in _load_prefix(self.r, JOURNAL_CLOSED_PREFIX) if int(C._f(d.get("exit_ts_ms"))) >= start]

    def _snapshot(self, positions, exec_states, exit_states) -> R.BrokerSnapshot:
        if self.broker_view is None:
            return R.ledger_snapshot(positions, exec_states, exit_states, source=self.mode)
        tags = {R._tag(o["order_id"]): o["order_id"] for o in R.internal_orders(exec_states, exit_states)}
        return self.broker_view.snapshot(tags)

    def _need_recon(self, st: C.BreakerState, now_ms: int) -> bool:
        if self.broker_view is None:
            return True                                        # ledger: cheap, every tick
        if st.state in (C.RECONCILING, C.EMERGENCY_STOP, C.RECOVERY_CHECK) or (
                st.state == C.TRADING_HALTED and not st.reconciled_ms):
            return True
        return now_ms - self.recon_ms >= self.cfg.recon_interval_sec * 1000

    # ── one cycle ──
    def tick(self, now_ms: int) -> C.BreakerState:
        r, cfg = self.r, self.cfg
        positions = _load_prefix(r, POSITION_OPEN_PREFIX)
        daily = _load(r, f"{JOURNAL_DAILY_PREFIX}{ist_date(now_ms)}") or {}
        realized = C._f(daily.get("realized_pnl"))
        exec_states = _load_prefix(r, EXEC_STATE_PREFIX)
        exit_states = _load_prefix(r, EXIT_STATE_PREFIX)
        closed = {str(s.get("trade_id")) for s in exec_states
                  if s.get("trade_id") and r.exists(f"{JOURNAL_CLOSED_PREFIX}{s.get('trade_id')}")}
        closed_today = self._closed_today(now_ms)
        commands, orders, rejects, approvals, raw_exec, placed = self._stream_events(now_ms)

        st = self.load_state()
        st0 = st
        st, events = self.apply_commands(st, now_ms)

        pnl = C.session_pnl(cfg, realized, positions)
        # an authorised recovery acknowledges the losing streak so far (the count restarts from it);
        # the daily loss cap is never acknowledged — the risk_budget check keeps it locked for the day
        since = int(C._f(dict(st.recovery).get("ts_ms"))) if st.state == C.RECOVERY_CHECK else st.reset_ms
        sess = C.session_stats(closed_today, positions, ist_day_start_ms(now_ms), since)
        gross = C.total_pnl(realized, positions)
        entry_orders = [f for f in placed if f.get("event") == "ORDER_PLACED"]

        findings = (C.check_loss_caps(cfg, realized, positions)
                    + C.check_session(cfg, sess["entries_today"], sess["loss_streak"])
                    + C.check_limits(cfg, positions, pnl["basis_pnl"], self.sectors)
                    + C.check_orders(cfg, entry_orders)
                    + C.check_mismatch(cfg, now_ms, positions, exec_states, exit_states, closed)
                    + C.check_watchdog(cfg, now_ms, approvals, commands, exec_states, exit_states, positions)
                    + C.check_abnormal(cfg, now_ms, orders, rejects, self._heartbeats(now_ms), self.prev_pnl, gross)
                    + self._fault_findings(now_ms, positions, exec_states, exit_states, raw_exec, placed))
        self.prev_pnl = gross

        recon_ok: Optional[bool] = None
        snap = None
        if self._need_recon(st, now_ms):
            snap = self._snapshot(positions, exec_states, exit_states)
            closed_tsyms = {str(c.get("tradingsymbol") or "") for c in closed_today}
            self.recon = R.reconcile(cfg, now_ms, positions, exec_states, exit_states, snap, closed_tsyms)
            self.recon_ms = now_ms
            recon_ok = self.recon.ok
        if self.recon is not None:
            findings += list(self.recon.findings)
        pending_cancel: List[str] = []
        if C.is_halted(st.state):
            cf, pending_cancel = R.verify_cancellations(cfg, now_ms, st.tripped_ms, exec_states, snap)
            findings += cf
            if cf and tuple(pending_cancel) != self.cancel_alerted:
                events.append({"event": "CANCEL_UNCONFIRMED", "reason": cf[0].detail, "positions": pending_cancel})
            self.cancel_alerted = tuple(pending_cancel) if cf else ()
        findings = C.apply_fault_response(cfg, findings)

        new, evs = C.advance(st, findings, now_ms, cfg)
        events += evs
        exit_ok = not any(f.code == "EXIT_ENGINE_STOPPED" for f in findings)
        if C.should_emergency_exit(new):
            new, evs = self._emergency(new, positions, now_ms, exit_ok)
            events += evs
        targets = C.trade_exit_targets(findings, new.exited)
        if targets:
            new, evs = self._trade_exits(new, [p for p in positions if str(p.get("trade_id")) in targets],
                                         now_ms, exit_ok)
            events += evs
        new, evs = C.progress(new, now_ms, recon_ok, self.recon.detail if self.recon else "")
        events += evs
        checks: List[C.Check] = []
        if new.state == C.RECOVERY_CHECK:
            checks = self._recovery_checks(findings, pnl, sess, pending_cancel)
            new, ev = C.evaluate_recovery(new, checks, now_ms)
            events.append(ev)
            if new.state == C.ARMED:
                self.prev_pnl = None

        for ev in events:
            self.publish(ev, now_ms, new.state)
            log.warning("CIRCUIT %s %s", ev.get("event"), ev.get("reason") or ev.get("failed") or ev.get("severity") or "")
        self.sync_kill_switch(new)
        if new != st0:
            self.save_state(new)
        r.set(LATEST_KEY, json.dumps({
            "ts_ms": now_ms, "state": new.state, "legacy_state": C.legacy_state(new.state), "severity": new.severity,
            "reason": new.reason, "blocks_entries": C.blocks_entries(new.state, new.entry_block),
            "pnl": round(gross, 2), "pnl_net": pnl, "session": sess, "open_positions": len(positions),
            "caps": {"daily_loss_cap": cfg.daily_loss_cap, "max_loss_per_trade": cfg.max_loss_per_trade,
                     "max_entries_per_day": cfg.max_entries_per_day,
                     "max_consecutive_losses": cfg.max_consecutive_losses, "pnl_basis": cfg.pnl_basis,
                     "critical_fault_response": cfg.critical_fault_response,
                     "emergency_exit_enabled": self.emergency_exit},
            "recon": self.recon.to_dict() if self.recon else None,
            "recovery_checks": [c.to_dict() for c in checks],
            "findings": [f.to_dict() for f in findings]}, separators=(",", ":"), default=str))
        return new

    def _recovery_checks(self, findings: List[C.Finding], pnl: dict, sess: dict, pending_cancel: List[str]) -> List[C.Check]:
        codes = {f.code for f in findings}
        feed_bad = sorted(c for c in codes if c in ("STALE_FEED", "INVALID_PRICE", "CLOCK_SKEW"))
        eng_bad = sorted(f"{f.code}:{f.key}" for f in findings if f.code in ("EXIT_ENGINE_STOPPED", "STALE_HEARTBEAT",
                                                                         "RISK_ENGINE_STOPPED"))
        crit = sorted({f"{f.code}:{f.key}" if f.key else f.code for f in findings
                       if C._SEV_RANK.get(f.severity, 0) >= C._SEV_RANK[C.SEV_CRITICAL]})
        rc = self.recon
        return C.recovery_checks(
            self.cfg, pending_orders=(rc.pending_orders if rc else 0) + len(pending_cancel),
            recon_ok=rc.ok if rc else None, recon_detail=rc.detail if rc else "",
            feed_ok=not feed_bad, feed_detail=",".join(feed_bad),
            broker_ok=not any(f.code == "BROKER_UNAVAILABLE" for f in findings),
            basis_pnl=pnl["basis_pnl"], entries_today=sess["entries_today"],
            engines_ok=not eng_bad, engines_detail=",".join(eng_bad), active_critical=crit)

    def _exit_or_alert(self, st: C.BreakerState, positions: List[dict], now_ms: int, exit_ok: bool,
                       kind: str) -> List[dict]:
        tids = [str(p.get("trade_id") or "") for p in positions if C._f(p.get("qty")) > 0]
        if not tids:
            return []
        action = C.emergency_action(self.cfg, exit_ok)
        base = {"positions": tids, "severity": st.severity, "reason": st.reason, "action": action}
        if action == "ALERT":
            return [dict(base, event="OPERATOR_INTERVENTION",
                         reason=f"{kind}: positions left with the exit engine (CB_CRITICAL_FAULT_RESPONSE=alert)")]
        reqs = C.emergency_exit_requests(positions, now_ms, self.mode)
        if not self.emergency_exit:
            log.error("%s (shadow, CB_EMERGENCY_EXIT=0): would exit %s", kind, [q["trade_id"] for q in reqs])
            return [dict(base, event=f"{kind}_EXIT_SHADOW")]
        for q in reqs:
            self.r.xadd(EXIT_REQ_STREAM, q, maxlen=200000, approximate=True)
        log.error("%s exit requests published for %s", kind, [q["trade_id"] for q in reqs])
        return [dict(base, event=f"{kind}_EXIT_PUBLISHED", positions=[q["trade_id"] for q in reqs])]

    def _emergency(self, st: C.BreakerState, positions: List[dict], now_ms: int,
                   exit_ok: bool = True) -> Tuple[C.BreakerState, List[dict]]:
        evs = self._exit_or_alert(st, positions, now_ms, exit_ok, "EMERGENCY")
        done = tuple(sorted(set(st.exited) | {str(p.get("trade_id")) for p in positions if p.get("trade_id")}))
        return replace(st, emergency_handled=True, exited=done), evs

    def _trade_exits(self, st: C.BreakerState, positions: List[dict], now_ms: int,
                     exit_ok: bool) -> Tuple[C.BreakerState, List[dict]]:
        evs = self._exit_or_alert(st, positions, now_ms, exit_ok, "TRADE")
        done = tuple(sorted(set(st.exited) | {str(p.get("trade_id")) for p in positions}))
        return replace(st, exited=done), evs


def _arg(argv: List[str], name: str) -> str:
    return argv[argv.index(name) + 1] if name in argv and argv.index(name) + 1 < len(argv) else ""


def main(argv: List[str]) -> int:
    r = redis.from_url(REDIS_URL, decode_responses=True)
    now = lambda: int(time.time() * 1000)  # noqa: E731
    runner = CircuitRunner(r, broker_view=build_broker_view(EXEC_MODE))
    who, why = _arg(argv, "--who"), _arg(argv, "--why")
    if "--reset" in argv:
        st = runner.manual_reset(now(), who, why)
        latest = _load(r, LATEST_KEY) or {}
        print(f"circuit breaker -> {st.state}; kill switch = {r.get(KILL_SWITCH_KEY)!r}")
        for c in latest.get("recovery_checks") or []:
            print(f"  {'PASS' if c['ok'] else 'FAIL'} {c['name']}: {c['detail']}")
        return 0 if st.state == C.ARMED else 1
    if "--kill" in argv:
        st = runner.manual_kill(now(), who or os.getenv("USER", "cli"), why or "manual kill (CLI)")
        print(f"circuit breaker -> {st.state}; kill switch = {r.get(KILL_SWITCH_KEY)!r}")
        return 0
    if "--status" in argv:
        print(json.dumps(runner.load_state().to_dict(), indent=2), "kill_switch =", repr(r.get(KILL_SWITCH_KEY)))
        return 0
    runner.recover(now())
    log.info("START mode=%s emergency_exit=%s broker=%s cfg=%s", EXEC_MODE, EMERGENCY_EXIT,
             type(runner.broker_view).__name__ if runner.broker_view else "ledger", runner.cfg)
    fails = 0
    while True:
        try:
            runner.tick(now())
            fails = 0
        except Exception:
            fails += 1
            log.exception("TICK_FAILED (%d in a row)", fails)
            if fails >= MAX_TICK_FAILURES:          # the breaker itself is broken: stop new risk
                try:
                    runner.trip_kill_switch(C.BreakerState(C.LOCKED, severity=C.SEV_CRITICAL, reason="BREAKER_FAULT"))
                    runner.alert({"source": "circuit_breaker", "level": "URGENT", "code": "BREAKER_FAULT",
                                  "state": "", "message": f"{fails} evaluation failures in a row", "who": "",
                                  "trade_id": "", "ts_ms": str(now())})
                except Exception:
                    log.exception("BREAKER_FAULT kill switch failed")
        time.sleep(POLL_SEC)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
