"""
Module 16/17 — Circuit Breaker / Kill Switch (pure logic, no I/O).

Watches loss caps (net of charges), hard limits, executor-vs-journal mismatches, stuck
commands and abnormal behaviour, and drives the spec's 7-state machine (-3.docx §17.4):

    ARMED ──non-critical anomaly──> WARNING ──data validated & healthy──> ARMED
    ARMED / WARNING ──loss cap or command mismatch (CRITICAL)──> TRADING_HALTED
    any non-halted ──severe failure (EMERGENCY)──> EMERGENCY_STOP
    TRADING_HALTED / LOCKED ──critical threshold reached──> EMERGENCY_STOP
    TRADING_HALTED ──check broker state──> RECONCILING
    EMERGENCY_STOP ──emergency policy applied──> RECONCILING
    RECONCILING ──clean, non-critical origin (restore safe monitoring)──> TRADING_HALTED
    RECONCILING ──exposure / state unresolved, or critical origin (needs authorisation)──> LOCKED
    TRADING_HALTED / LOCKED ──authorised recovery attempt (who + why)──> RECOVERY_CHECK
    RECOVERY_CHECK ──checks pass──> ARMED          RECOVERY_CHECK ──checks fail──> LOCKED

Every state except ARMED / WARNING blocks new entries (the runner sets
md:control:kill_switch = "1", the key ICARE, ranking and the executor already read).
WARNING can also block entries without latching (entry_block: stale feed, invalid prices,
clock skew, a capacity limit reached) and releases the block once the data is healthy.
A halt never clears by itself (also across restarts): only an authorised recovery whose
checks pass returns to ARMED.

Backward compatibility: the old 3-state names stay readable. TRIPPED is kept as a constant;
legacy_state() maps the 5 halting states to TRIPPED and BreakerState.from_dict() maps a
persisted "TRIPPED" document onto the new machine.

Inputs are plain dicts (JSON documents from Redis):
  position   md:position:open:* (PaperPosition.to_dict)
  exec_state md:exec:state:*    (ExecState.to_dict)
  exit_state md:exec:exit_state:* (ExitState.to_dict)
"""

from __future__ import annotations

import math
import os
from dataclasses import dataclass, replace
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from app.order_executor.charges import ChargeRates, charges, load_rates
from .utils import env_float

# ── states ───────────────────────────────────────────────────────────────────
ARMED, WARNING = "ARMED", "WARNING"
TRADING_HALTED, EMERGENCY_STOP = "TRADING_HALTED", "EMERGENCY_STOP"
RECONCILING, LOCKED, RECOVERY_CHECK = "RECONCILING", "LOCKED", "RECOVERY_CHECK"
STATES = (ARMED, WARNING, TRADING_HALTED, EMERGENCY_STOP, RECONCILING, LOCKED, RECOVERY_CHECK)
HALT_STATES = frozenset({TRADING_HALTED, EMERGENCY_STOP, RECONCILING, LOCKED, RECOVERY_CHECK})
TRIPPED = "TRIPPED"           # legacy 3-state name (ARMED / WARNING / TRIPPED) = any halting state

SEV_WARNING, SEV_CRITICAL, SEV_EMERGENCY = "WARNING", "CRITICAL", "EMERGENCY"
_SEV_RANK = {"": 0, SEV_WARNING: 1, SEV_CRITICAL: 2, SEV_EMERGENCY: 3}

RESPONSE_EXIT, RESPONSE_ALERT = "exit", "alert"          # critical fault response toggle
PNL_TOTAL, PNL_REALIZED = "total", "realized"            # daily loss basis toggle

# Critical faults (as opposed to limit breaches): with CB_CRITICAL_FAULT_RESPONSE=exit a CRITICAL
# finding with one of these codes is promoted to EMERGENCY (halt entries, reconcile, then the
# emergency policy for open positions). With =alert it stays a TRADING_HALT + urgent alert.
CRITICAL_FAULT_CODES = frozenset({
    "DAILY_LOSS_CAP",                 # spec §2.1: cap reached -> "initiate the configured emergency response"
    "EXIT_FILLED_POSITION_OPEN", "BROKER_HOLDS_CLOSED_POSITION", "UNEXPECTED_BROKER_POSITION",
    "EXIT_NOT_FILLED", "EXIT_ENGINE_STOPPED", "CANCEL_UNCONFIRMED", "INVALID_POSITION_DATA",
    "DUPLICATE_EXIT", "BROKER_SHORT_POSITION",
})

# executor terminal states that leave a position (mirrors app.order_executor.state.WITH_FILL)
ENTRY_FILLED = frozenset({"FILLED", "PARTIAL_FILL_TIMEOUT", "PARTIAL_FILL_STOPPED", "PARTIAL_KILLED"})
ENTRY_TERMINAL = ENTRY_FILLED | frozenset({
    "CANCELLED_TIMEOUT", "ABORTED_SLIPPAGE_LIMIT", "ABORTED_PRICE_BAND", "REJECTED_BY_BROKER", "KILLED",
    "REJECTED_BEFORE_EXECUTION"})
EXIT_TERMINAL = frozenset({"EXIT_FILLED", "EXIT_FAILED"})


def is_halted(state: str) -> bool:
    return state in HALT_STATES


def blocks_entries(state: str, entry_block: bool = False) -> bool:
    return state in HALT_STATES or (state == WARNING and entry_block)


def legacy_state(state: str) -> str:
    """The 3-state view (ARMED / WARNING / TRIPPED) for readers of the old md:circuit:state."""
    return TRIPPED if state in HALT_STATES or state == TRIPPED else state


def _f(v, d: float = 0.0) -> float:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return d
    return x if math.isfinite(x) else d


def _env_choice(name: str, default: str, allowed: Sequence[str]) -> str:
    v = os.getenv(name, default).strip().lower()
    return v if v in allowed else default


@dataclass(frozen=True)
class CircuitConfig:
    # prototype risk controls (spec §17.3) — a starting point, not a live recommendation
    daily_loss_cap: float = 4500.0           # Rs, net of charges (basis: pnl_basis)
    max_loss_per_trade: float = 1500.0       # Rs, net unrealized loss of one open position
    max_entries_per_day: int = 5
    max_consecutive_losses: int = 3          # halt after this many losing trades in a row (today)
    pnl_basis: str = PNL_TOTAL               # "total" = realized + unrealized, "realized" = closed only
    net_of_charges: bool = True              # deduct brokerage / STT / exchange / SEBI / stamp / GST
    critical_fault_response: str = RESPONSE_EXIT   # "exit" or "alert" (halt + operator intervention)
    # hard limits (spec §17.2.2)
    max_open_positions: int = 5              # same value as ICARE_MAX_OPEN_TRADES
    max_capital_deployed: float = 100000.0   # Rs, sum(entry x qty)  (TOTAL_CAPITAL)
    max_open_risk: float = 4500.0            # Rs, sum((entry - SL) x qty); also checked vs remaining budget
    max_correlated_loss: float = 3000.0      # Rs, net loss of >= 2 positions on the same sector/underlying + side
    max_order_qty: float = 0.0               # units per entry order (0 = off)
    max_order_lots: int = 10                 # lots per entry order (0 = off)
    max_order_value: float = 100000.0        # Rs per entry order (0 = off)
    max_total_exposure: float = 500000.0     # Rs, sum(qty * premium) of open positions (mark)
    warn_fraction: float = 0.8               # WARNING at this fraction of a cap
    emergency_multiple: float = 1.5          # EMERGENCY when a loss cap is exceeded by this multiple
    # mismatch / watchdog / abnormal
    mismatch_grace_sec: float = 120.0
    qty_tolerance: float = 1.0               # units
    exit_unfilled_sec: float = 180.0
    cmd_timeout_sec: float = 120.0           # ICARE approval -> executor COMMAND
    exec_fill_timeout_sec: float = 300.0     # executor entry not terminal
    exit_fill_timeout_sec: float = 300.0     # exit state not terminal (CRITICAL at 3x)
    max_orders_per_min: int = 30
    max_rejects_window: int = 5              # ORDER_REJECTED in window (CRITICAL at 2x)
    reject_window_sec: float = 300.0
    heartbeat_max_age_sec: float = 120.0
    pnl_jump: float = 15000.0                # Rs change of total PnL between two checks
    warn_clear_sec: float = 300.0            # WARNING -> ARMED after this long without findings
    block_clear_sec: float = 30.0            # WARNING entry block released after this long without a blocking finding
    check_mismatch_entries: bool = True      # off in shadow mode (no md:exec:fill -> no journal position)
    # fault monitor (app/circuit_faults.py)
    feed_stale_sec: float = 30.0             # market feed silent this long (market hours) -> entry block
    feed_dead_sec: float = 300.0             # ... this long -> TRADING_HALTED
    risk_stale_sec: float = 60.0             # ICARE heartbeat silent this long (market hours) -> entry block
    risk_dead_sec: float = 300.0             # ... this long -> TRADING_HALTED (failed risk control, spec §2.5)
    max_clock_skew_sec: float = 5.0          # local vs Redis / exchange clock
    exit_engine_max_age_sec: float = 120.0   # exit engine state for an open position older than this
    cancel_verify_sec: float = 60.0          # pending entry still working this long after the kill switch
    recon_interval_sec: float = 60.0         # broker reconciliation cadence while halted / in live
    operators: Tuple[str, ...] = ()          # authorised operators for a reset (empty = anyone named)

    @staticmethod
    def from_env() -> "CircuitConfig":
        d = CircuitConfig()
        g = env_float
        ops = tuple(sorted(o.strip().lower() for o in os.getenv("CB_OPERATORS", "").split(",") if o.strip()))
        return CircuitConfig(
            daily_loss_cap=g("CB_DAILY_LOSS_CAP", d.daily_loss_cap),
            max_loss_per_trade=g("CB_MAX_LOSS_PER_TRADE", d.max_loss_per_trade),
            max_entries_per_day=int(g("CB_MAX_ENTRIES_PER_DAY", d.max_entries_per_day)),
            max_consecutive_losses=int(g("CB_MAX_CONSECUTIVE_LOSSES", d.max_consecutive_losses)),
            pnl_basis=_env_choice("CB_PNL_BASIS", d.pnl_basis, (PNL_TOTAL, PNL_REALIZED)),
            net_of_charges=os.getenv("CB_PNL_NET_OF_CHARGES", "1") != "0",
            critical_fault_response=_env_choice("CB_CRITICAL_FAULT_RESPONSE", d.critical_fault_response,
                                                (RESPONSE_EXIT, RESPONSE_ALERT)),
            max_open_positions=int(g("CB_MAX_OPEN_POSITIONS", d.max_open_positions)),
            max_capital_deployed=g("CB_MAX_CAPITAL_DEPLOYED", d.max_capital_deployed),
            max_open_risk=g("CB_MAX_OPEN_RISK", d.max_open_risk),
            max_correlated_loss=g("CB_MAX_CORRELATED_LOSS", d.max_correlated_loss),
            max_order_qty=g("CB_MAX_ORDER_QTY", d.max_order_qty),
            max_order_lots=int(g("CB_MAX_ORDER_LOTS", d.max_order_lots)),
            max_order_value=g("CB_MAX_ORDER_VALUE", d.max_order_value),
            max_total_exposure=g("CB_MAX_TOTAL_EXPOSURE", d.max_total_exposure),
            warn_fraction=g("CB_WARN_FRACTION", d.warn_fraction),
            emergency_multiple=g("CB_EMERGENCY_MULTIPLE", d.emergency_multiple),
            mismatch_grace_sec=g("CB_MISMATCH_GRACE_SEC", d.mismatch_grace_sec),
            qty_tolerance=g("CB_QTY_TOLERANCE", d.qty_tolerance),
            exit_unfilled_sec=g("CB_EXIT_UNFILLED_SEC", d.exit_unfilled_sec),
            cmd_timeout_sec=g("CB_CMD_TIMEOUT_SEC", d.cmd_timeout_sec),
            exec_fill_timeout_sec=g("CB_EXEC_FILL_TIMEOUT_SEC", d.exec_fill_timeout_sec),
            exit_fill_timeout_sec=g("CB_EXIT_FILL_TIMEOUT_SEC", d.exit_fill_timeout_sec),
            max_orders_per_min=int(g("CB_MAX_ORDERS_PER_MIN", d.max_orders_per_min)),
            max_rejects_window=int(g("CB_MAX_REJECTS", d.max_rejects_window)),
            reject_window_sec=g("CB_REJECT_WINDOW_SEC", d.reject_window_sec),
            heartbeat_max_age_sec=g("CB_HEARTBEAT_MAX_AGE_SEC", d.heartbeat_max_age_sec),
            pnl_jump=g("CB_PNL_JUMP", d.pnl_jump),
            warn_clear_sec=g("CB_WARN_CLEAR_SEC", d.warn_clear_sec),
            block_clear_sec=g("CB_BLOCK_CLEAR_SEC", d.block_clear_sec),
            check_mismatch_entries=os.getenv("EXEC_MODE", "shadow").lower() != "shadow",
            feed_stale_sec=g("CB_FEED_STALE_SEC", d.feed_stale_sec),
            feed_dead_sec=g("CB_FEED_DEAD_SEC", d.feed_dead_sec),
            risk_stale_sec=g("CB_RISK_STALE_SEC", d.risk_stale_sec),
            risk_dead_sec=g("CB_RISK_DEAD_SEC", d.risk_dead_sec),
            max_clock_skew_sec=g("CB_MAX_CLOCK_SKEW_SEC", d.max_clock_skew_sec),
            exit_engine_max_age_sec=g("CB_EXIT_ENGINE_MAX_AGE_SEC", d.exit_engine_max_age_sec),
            cancel_verify_sec=g("CB_CANCEL_VERIFY_SEC", d.cancel_verify_sec),
            recon_interval_sec=g("CB_RECON_INTERVAL_SEC", d.recon_interval_sec),
            operators=ops,
        )


@dataclass(frozen=True)
class Finding:
    code: str
    severity: str
    detail: str = ""
    key: str = ""          # trade_id / tsym / stream the finding is about
    block: bool = False    # WARNING that still blocks new entries (non-latching)

    def to_dict(self) -> dict:
        return {"code": self.code, "severity": self.severity, "detail": self.detail, "key": self.key,
                "block": self.block}


def worst(findings: Iterable[Finding]) -> str:
    return max((f.severity for f in findings), key=lambda s: _SEV_RANK.get(s, 0), default="")


def _cap_severity(value: float, cap: float, cfg: CircuitConfig) -> str:
    """Severity of a non-negative loss measure against its cap ('' when comfortably below)."""
    if cap <= 0:
        return ""
    if value >= cap * cfg.emergency_multiple:
        return SEV_EMERGENCY
    if value >= cap:
        return SEV_CRITICAL
    if value >= cap * cfg.warn_fraction:
        return SEV_WARNING
    return ""


def _capacity(code: str, value: float, cap: float, cfg: CircuitConfig, fmt: str = "{:.0f}") -> List[Finding]:
    """
    A capacity limit (capital deployed, open risk, open positions): reaching it blocks further
    entries without latching (positions closing frees it); exceeding it by emergency_multiple
    means something bypassed the limit -> CRITICAL halt.
    """
    if cap <= 0:
        return []
    d = f"value={fmt.format(value)} cap={fmt.format(cap)}"
    if value >= cap * cfg.emergency_multiple:
        return [Finding(code, SEV_CRITICAL, d)]
    if value >= cap:
        return [Finding(code, SEV_WARNING, d, block=True)]
    if value >= cap * cfg.warn_fraction:
        return [Finding(code, SEV_WARNING, d)]
    return []


# ── 1. loss caps (net of charges) ────────────────────────────────────────────
_RATES: Optional[ChargeRates] = None


def default_rates() -> ChargeRates:
    """charges.json (same file the executor and journal use), loaded once."""
    global _RATES
    if _RATES is None:
        _RATES = load_rates()
    return _RATES


def position_pnl(pos: dict) -> float:
    """Gross mark-to-market PnL of an open position (premium move only)."""
    px = pos.get("last_premium")
    px = _f(px) if px not in (None, "") else _f(pos.get("entry_premium"))
    return (px - _f(pos.get("entry_premium"))) * _f(pos.get("qty"))


def position_charges(pos: dict, rates: Optional[ChargeRates]) -> float:
    """
    Charges attributable to an open position: its share of the entry charges (executor-reported
    context.entry_charges, else a one-order BUY estimate) + an estimated one-order SELL at the mark.
    Realized PnL from the journal is already net (apply_charges), so closed trades are never charged twice.
    """
    if rates is None:
        return 0.0
    qty, entry = _f(pos.get("qty")), _f(pos.get("entry_premium"))
    if qty <= 0:
        return 0.0
    orig = _f(pos.get("orig_qty")) or qty
    ctx = pos.get("context") if isinstance(pos.get("context"), dict) else {}
    rep = ctx.get("entry_charges")
    entry_ch = _f(rep) if rep not in (None, "") else charges("BUY", entry * orig, 1, rates)["total"]
    mark = _f(pos.get("last_premium")) or entry
    return round(entry_ch * qty / orig + charges("SELL", mark * qty, 1, rates)["total"], 2)


def position_net_pnl(pos: dict, rates: Optional[ChargeRates]) -> float:
    return position_pnl(pos) - position_charges(pos, rates)


def session_pnl(cfg: CircuitConfig, realized_net: float, positions: List[dict],
                rates: Optional[ChargeRates] = None) -> Dict[str, float]:
    """Daily P&L breakdown. `basis_pnl` is what the daily cap is compared with."""
    rates = (rates or default_rates()) if cfg.net_of_charges else None
    gross = sum(position_pnl(p) for p in positions)
    ch = sum(position_charges(p, rates) for p in positions)
    total = realized_net + gross - ch
    return {"realized": round(realized_net, 2), "unrealized_gross": round(gross, 2), "open_charges": round(ch, 2),
            "unrealized_net": round(gross - ch, 2), "total": round(total, 2),
            "basis": cfg.pnl_basis, "basis_pnl": round(realized_net if cfg.pnl_basis == PNL_REALIZED else total, 2)}


def total_pnl(realized: float, positions: List[dict]) -> float:
    return realized + sum(position_pnl(p) for p in positions)


def check_loss_caps(cfg: CircuitConfig, realized_pnl: float, positions: List[dict],
                    rates: Optional[ChargeRates] = None) -> List[Finding]:
    out: List[Finding] = []
    rates = (rates or default_rates()) if cfg.net_of_charges else None
    pnl = session_pnl(cfg, realized_pnl, positions, rates)["basis_pnl"]
    sev = _cap_severity(-pnl, cfg.daily_loss_cap, cfg)
    if sev:
        out.append(Finding("DAILY_LOSS_CAP", sev, f"pnl={pnl:.0f} cap={cfg.daily_loss_cap:.0f} basis={cfg.pnl_basis}"))
    for p in positions:
        loss = -position_net_pnl(p, rates)
        sev = _cap_severity(loss, cfg.max_loss_per_trade, cfg)
        if sev:
            out.append(Finding("TRADE_LOSS_CAP", sev, f"loss={loss:.0f} cap={cfg.max_loss_per_trade:.0f}",
                               str(p.get("trade_id") or "")))
    exposure = sum(_f(p.get("qty")) * (_f(p.get("last_premium")) or _f(p.get("entry_premium"))) for p in positions)
    sev = _cap_severity(exposure, cfg.max_total_exposure, cfg)
    if sev:
        out.append(Finding("EXPOSURE_CAP", sev, f"exposure={exposure:.0f} cap={cfg.max_total_exposure:.0f}"))
    return out


# ── 1b. session limits: entries per day, consecutive losses ───────────────────
def session_stats(closed_records: Iterable[dict], positions: Iterable[dict], day_start_ms: int,
                  streak_since_ms: int = 0) -> Dict[str, int]:
    """
    entries today = distinct trade_ids entered today (closed or still open);
    loss_streak   = trailing run of net-losing trades closed today after `streak_since_ms`
                    (an authorised reset restarts the count).
    """
    entries = set()
    closed = []
    for c in closed_records:
        tid = str(c.get("trade_id") or "")
        if int(_f(c.get("entry_ts_ms"))) >= day_start_ms and tid:
            entries.add(tid)
        xt = int(_f(c.get("exit_ts_ms")))
        if xt >= max(day_start_ms, streak_since_ms):
            closed.append((xt, _f(c.get("pnl"))))
    for p in positions:
        if int(_f(p.get("entry_ts_ms"))) >= day_start_ms and p.get("trade_id"):
            entries.add(str(p.get("trade_id")))
    streak = 0
    for _, pnl in sorted(closed, reverse=True):
        if pnl < 0:
            streak += 1
        else:
            break
    return {"entries_today": len(entries), "loss_streak": streak, "closed_today": len(closed)}


def check_session(cfg: CircuitConfig, entries_today: int, loss_streak: int) -> List[Finding]:
    out: List[Finding] = []
    m = cfg.max_entries_per_day
    if m > 0:
        if entries_today > m:
            out.append(Finding("MAX_ENTRIES_EXCEEDED", SEV_CRITICAL, f"entries={entries_today} max={m}"))
        elif entries_today >= m:
            out.append(Finding("MAX_ENTRIES_REACHED", SEV_WARNING, f"entries={entries_today} max={m}", block=True))
    if cfg.max_consecutive_losses > 0 and loss_streak >= cfg.max_consecutive_losses:
        out.append(Finding("CONSECUTIVE_LOSSES", SEV_CRITICAL,
                           f"streak={loss_streak} max={cfg.max_consecutive_losses}"))
    return out


# ── 1c. hard limits: positions, capital, open risk, correlated loss, order size ─
def position_risk(p: dict) -> float:
    """(entry - SL) x qty; a missing / invalid stop puts the whole premium at risk."""
    qty, entry, sl = _f(p.get("qty")), _f(p.get("entry_premium")), _f(p.get("sl_premium"))
    if qty <= 0 or entry <= 0:
        return 0.0
    per = entry - sl if 0 < sl < entry else entry
    return per * qty


def correlation_key(p: dict, sector_of: Optional[Dict[str, str]] = None) -> str:
    """Positions that move together: same sector (else underlying) and same option side (CE / PE)."""
    sym = str(p.get("symbol") or "").upper()
    grp = (sector_of or {}).get(sym) or sym
    side = str(p.get("side") or "").upper() or ("CE" if str(p.get("tradingsymbol") or "").endswith("CE") else "PE")
    return f"{grp}:{side}"


def check_limits(cfg: CircuitConfig, positions: List[dict], basis_pnl: float = 0.0,
                 sector_of: Optional[Dict[str, str]] = None, rates: Optional[ChargeRates] = None) -> List[Finding]:
    out: List[Finding] = []
    live = [p for p in positions if _f(p.get("qty")) > 0]
    n, m = len(live), cfg.max_open_positions
    if m > 0:
        if n > m:
            out.append(Finding("OPEN_POSITIONS_LIMIT", SEV_CRITICAL, f"open={n} max={m}"))
        elif n >= m:
            out.append(Finding("OPEN_POSITIONS_LIMIT", SEV_WARNING, f"open={n} max={m}", block=True))
    capital = sum(_f(p.get("entry_premium")) * _f(p.get("qty")) for p in live)
    out += _capacity("CAPITAL_DEPLOYED", capital, cfg.max_capital_deployed, cfg)
    risk = sum(position_risk(p) for p in live)
    out += _capacity("OPEN_RISK", risk, cfg.max_open_risk, cfg)
    budget = cfg.daily_loss_cap + min(basis_pnl, 0.0)       # what is left of today's loss cap
    if cfg.daily_loss_cap > 0 and live and risk > budget:
        out.append(Finding("OPEN_RISK_EXCEEDS_BUDGET", SEV_WARNING, f"open_risk={risk:.0f} budget={budget:.0f}",
                           block=True))
    if cfg.max_correlated_loss > 0:
        rates = (rates or default_rates()) if cfg.net_of_charges else None
        groups: Dict[str, List[dict]] = {}
        for p in live:
            groups.setdefault(correlation_key(p, sector_of), []).append(p)
        for k, ps in sorted(groups.items()):
            if len(ps) < 2:
                continue
            loss = -sum(position_net_pnl(p, rates) for p in ps)
            sev = _cap_severity(loss, cfg.max_correlated_loss, cfg)
            if sev:
                out.append(Finding("CORRELATED_LOSS", SEV_CRITICAL if sev == SEV_EMERGENCY else sev,
                                   f"loss={loss:.0f} cap={cfg.max_correlated_loss:.0f} n={len(ps)}", k))
    return out


def order_violations(cfg: CircuitConfig, qty: float, price: float, lots: float = 0.0) -> List[str]:
    """Pre-trade hard limits for one ENTRY order (usable by the executor before it places)."""
    out = []
    if cfg.max_order_qty > 0 and qty > cfg.max_order_qty:
        out.append("MAX_ORDER_QTY")
    if cfg.max_order_lots > 0 and lots > cfg.max_order_lots:
        out.append("MAX_ORDER_LOTS")
    if cfg.max_order_value > 0 and qty * price > cfg.max_order_value:
        out.append("MAX_ORDER_VALUE")
    return out


def order_lots_cap(cfg: CircuitConfig, price: float, lot: int) -> Optional[int]:
    """Most lots one entry order may carry under the hard limits (None = no limit). Pre-trade slice clip."""
    caps = []
    if cfg.max_order_lots > 0:
        caps.append(int(cfg.max_order_lots))
    if lot > 0 and cfg.max_order_qty > 0:
        caps.append(int(cfg.max_order_qty // lot))
    if lot > 0 and price > 0 and cfg.max_order_value > 0:
        caps.append(int(cfg.max_order_value // (price * lot)))
    return min(caps) if caps else None


def check_orders(cfg: CircuitConfig, entry_orders: List[dict]) -> List[Finding]:
    """entry_orders: md:exec ORDER_PLACED events {trade_id, qty, price, lots}. A placed order over a hard limit = limits failing."""
    out: List[Finding] = []
    for o in entry_orders:
        qty, px, lots = _f(o.get("qty")), _f(o.get("price")), _f(o.get("lots"))
        for v in order_violations(cfg, qty, px, lots):
            out.append(Finding("ORDER_LIMIT", SEV_CRITICAL, f"{v} qty={qty:g} lots={lots:g} price={px:g}",
                               str(o.get("trade_id") or o.get("order_id") or "")))
    return out


# ── 2. entry / exit mismatch ─────────────────────────────────────────────────
def filled_units(state: dict) -> float:
    return sum(_f(f[1]) for f in (state.get("fills") or []) if isinstance(f, (list, tuple)) and len(f) > 1)


def check_mismatch(cfg: CircuitConfig, now_ms: int, positions: List[dict], exec_states: List[dict],
                   exit_states: List[dict], closed_trade_ids: Iterable[str] = ()) -> List[Finding]:
    out: List[Finding] = []
    closed = set(closed_trade_ids)
    pos_by_tid = {str(p.get("trade_id")): p for p in positions}
    grace = cfg.mismatch_grace_sec * 1000
    if cfg.check_mismatch_entries:
        for st in exec_states:
            tid = str(st.get("trade_id") or "")
            if st.get("status") not in ENTRY_FILLED:
                continue
            fin = int(_f(st.get("finished_ms")))
            if fin and now_ms - fin < grace:
                continue
            units = filled_units(st)
            pos = pos_by_tid.get(tid)
            if pos is None:
                if tid not in closed and units > 0:
                    out.append(Finding("ENTRY_FILLED_NO_POSITION", SEV_CRITICAL,
                                       f"filled={units:g} but no open position and no closed record", tid))
                continue
            orig = _f(pos.get("orig_qty")) or _f(pos.get("qty"))
            if units > 0 and abs(orig - units) > cfg.qty_tolerance and not pos.get("exit_pending"):
                out.append(Finding("ENTRY_QTY_MISMATCH", SEV_CRITICAL,
                                   f"executor filled={units:g} journal qty={orig:g}", tid))
    exit_by_tid: Dict[str, List[dict]] = {}
    for xs in exit_states:
        exit_by_tid.setdefault(str(xs.get("position_trade_id")), []).append(xs)
    for tid, pos in pos_by_tid.items():
        for xs in exit_by_tid.get(tid, []):
            if xs.get("status") == "EXIT_FILLED" and filled_units(xs) >= _f(pos.get("qty")) - cfg.qty_tolerance > 0:
                fin = int(_f(xs.get("finished_ms")))
                if not fin or now_ms - fin >= grace:
                    out.append(Finding("EXIT_FILLED_POSITION_OPEN", SEV_CRITICAL,
                                       f"exit filled={filled_units(xs):g} but position qty={_f(pos.get('qty')):g}", tid))
            xt = str(xs.get("tradingsymbol") or "")
            if xt and pos.get("tradingsymbol") and xt != str(pos.get("tradingsymbol")):
                out.append(Finding("EXIT_SYMBOL_MISMATCH", SEV_CRITICAL,
                                   f"exit {xt} vs position {pos.get('tradingsymbol')}", tid))
            if xs.get("status") not in EXIT_TERMINAL:
                want = _f(xs.get("qty")) - filled_units(xs)          # still to sell
                if want > _f(pos.get("qty")) + cfg.qty_tolerance:
                    out.append(Finding("EXIT_QTY_EXCEEDS_POSITION", SEV_CRITICAL,
                                       f"exit remaining={want:g} > open qty={_f(pos.get('qty')):g}", tid))
        req = int(_f(pos.get("exit_requested_ms")))
        if pos.get("exit_pending") and req and now_ms - req >= cfg.exit_unfilled_sec * 1000:
            out.append(Finding("EXIT_COMMANDED_NOT_FILLED", SEV_WARNING,
                               f"reason={pos.get('exit_pending')} age={(now_ms - req) / 1000:.0f}s", tid))
    return out


# ── 3. command watchdog ──────────────────────────────────────────────────────
def check_watchdog(cfg: CircuitConfig, now_ms: int, approvals: List[dict], exec_commands: List[dict],
                   exec_states: List[dict], exit_states: List[dict], positions: List[dict]) -> List[Finding]:
    """approvals: [{tsym, ts_ms}] ICARE APPROVED; exec_commands: [{tsym, ts_ms}] executor COMMAND events."""
    out: List[Finding] = []
    cmds: Dict[str, List[int]] = {}
    for c in exec_commands:
        cmds.setdefault(str(c.get("tsym")), []).append(int(_f(c.get("ts_ms"))))
    t = cfg.cmd_timeout_sec * 1000
    for a in approvals:
        ts, tsym = int(_f(a.get("ts_ms"))), str(a.get("tsym"))
        if not (t <= now_ms - ts <= 3 * t):
            continue
        if not any(c >= ts - 1000 for c in cmds.get(tsym, [])):
            out.append(Finding("APPROVAL_NOT_ACTED", SEV_WARNING, f"no executor COMMAND {(now_ms - ts) / 1000:.0f}s", tsym))
    for st in exec_states:
        if st.get("status") in ENTRY_TERMINAL:
            continue
        age = now_ms - int(_f(st.get("received_ms")))
        if st.get("received_ms") and age > cfg.exec_fill_timeout_sec * 1000:
            out.append(Finding("ENTRY_NOT_FILLED", SEV_WARNING, f"status={st.get('status')} age={age / 1000:.0f}s",
                               str(st.get("trade_id") or "")))
    active_exit = set()
    for xs in exit_states:
        if xs.get("status") in EXIT_TERMINAL:
            continue
        active_exit.add(str(xs.get("position_trade_id")))
        age = now_ms - int(_f(xs.get("received_ms")))
        if xs.get("received_ms") and age > cfg.exit_fill_timeout_sec * 1000:
            sev = SEV_CRITICAL if age > 3 * cfg.exit_fill_timeout_sec * 1000 else SEV_WARNING
            out.append(Finding("EXIT_NOT_FILLED", sev, f"status={xs.get('status')} age={age / 1000:.0f}s",
                               str(xs.get("position_trade_id") or "")))
    for p in positions:
        req = int(_f(p.get("exit_requested_ms")))
        tid = str(p.get("trade_id"))
        if p.get("exit_pending") and req and now_ms - req > cfg.cmd_timeout_sec * 1000 and tid not in active_exit:
            out.append(Finding("EXIT_REQUEST_NOT_ACTED", SEV_WARNING, f"no exit state {(now_ms - req) / 1000:.0f}s", tid))
    return out


# ── 4. abnormal behaviour ────────────────────────────────────────────────────
def check_abnormal(cfg: CircuitConfig, now_ms: int, order_ts: List[int], reject_ts: List[int],
                   heartbeats: Dict[str, Optional[int]], prev_pnl: Optional[float],
                   cur_pnl: Optional[float]) -> List[Finding]:
    out: List[Finding] = []
    n = sum(1 for t in order_ts if now_ms - t <= 60_000)
    if n > cfg.max_orders_per_min:
        out.append(Finding("ORDER_RATE", SEV_CRITICAL, f"{n} orders in 60s (max {cfg.max_orders_per_min})"))
    rj = sum(1 for t in reject_ts if now_ms - t <= cfg.reject_window_sec * 1000)
    if rj >= cfg.max_rejects_window:
        sev = SEV_CRITICAL if rj >= 2 * cfg.max_rejects_window else SEV_WARNING
        out.append(Finding("REPEATED_REJECTIONS", sev, f"{rj} rejections in {cfg.reject_window_sec:.0f}s"))
    for name, ts in sorted(heartbeats.items()):
        if ts is None or now_ms - ts > cfg.heartbeat_max_age_sec * 1000:
            age = "never" if ts is None else f"{(now_ms - ts) / 1000:.0f}s"
            out.append(Finding("STALE_HEARTBEAT", SEV_WARNING, f"age={age}", name))
    if prev_pnl is not None and cur_pnl is not None and cfg.pnl_jump > 0 and abs(cur_pnl - prev_pnl) >= cfg.pnl_jump:
        out.append(Finding("PNL_JUMP", SEV_CRITICAL, f"{prev_pnl:.0f} -> {cur_pnl:.0f}"))
    return out


# open positions nobody manages: the alert-only response has no safety plan for them, so these
# are promoted to EMERGENCY under either response (emergency_action() then exits)
UNMANAGED_CODES = frozenset({"EXIT_ENGINE_STOPPED"})


def apply_fault_response(cfg: CircuitConfig, findings: List[Finding]) -> List[Finding]:
    """CB_CRITICAL_FAULT_RESPONSE=exit: a CRITICAL critical-fault finding becomes EMERGENCY (-> EMERGENCY_STOP)."""
    codes = CRITICAL_FAULT_CODES if cfg.critical_fault_response == RESPONSE_EXIT else UNMANAGED_CODES
    return [replace(f, severity=SEV_EMERGENCY) if f.severity == SEV_CRITICAL and f.code in codes
            else f for f in findings]


# ── 6. state machine ─────────────────────────────────────────────────────────
@dataclass(frozen=True)
class BreakerState:
    state: str = ARMED
    since_ms: int = 0
    severity: str = ""
    reason: str = ""
    findings: Tuple[dict, ...] = ()
    last_finding_ms: int = 0          # last time a WARNING finding was present
    tripped_ms: int = 0               # when the current halt started (cancel verification clock)
    emergency_handled: bool = False   # emergency policy already applied for this halt
    entry_block: bool = False         # WARNING that blocks entries (non-latching)
    last_block_ms: int = 0
    origin: str = ""                  # TRADING_HALTED / EMERGENCY_STOP that started this halt
    reconciled_ms: int = 0            # last broker reconciliation while halted
    manual: Tuple[Tuple[str, str], ...] = ()     # manual kill: (("who", ..), ("why", ..), ("ts_ms", ..))
    recovery: Tuple[Tuple[str, str], ...] = ()   # authorised recovery request: who / why / ts_ms
    reset_ms: int = 0                 # last authorised reset (restarts the consecutive-loss count)
    exited: Tuple[str, ...] = ()      # trade_ids already sent a per-trade emergency exit

    def to_dict(self) -> dict:
        d = dict(self.__dict__)
        d["findings"] = list(self.findings)
        d["manual"] = dict(self.manual)
        d["recovery"] = dict(self.recovery)
        d["exited"] = list(self.exited)
        d["legacy_state"] = legacy_state(self.state)
        d["blocks_entries"] = blocks_entries(self.state, self.entry_block)
        return d

    @staticmethod
    def from_dict(d: Optional[dict]) -> "BreakerState":
        if not d:
            return BreakerState()
        kw = {k: v for k, v in d.items() if k in BreakerState.__dataclass_fields__}
        kw["findings"] = tuple(kw.get("findings") or ())
        kw["exited"] = tuple(str(x) for x in (kw.get("exited") or ()))
        for k in ("manual", "recovery"):
            v = kw.get(k) or {}
            kw[k] = tuple(sorted((str(a), str(b)) for a, b in (v.items() if isinstance(v, dict) else v)))
        s = kw.get("state")
        if s == TRIPPED:                    # persisted by the old 3-state breaker
            if kw.get("severity") == SEV_EMERGENCY:
                s = LOCKED if kw.get("emergency_handled") else EMERGENCY_STOP
            else:
                s = TRADING_HALTED
            kw.setdefault("origin", s if s != LOCKED else EMERGENCY_STOP)
        elif s not in STATES:               # cannot tell what state we were in -> do not trade
            s, kw["reason"], kw["origin"] = LOCKED, "STATE_UNKNOWN", LOCKED
        kw["state"] = s
        try:
            return BreakerState(**kw)
        except TypeError:
            return BreakerState(LOCKED, reason="STATE_UNKNOWN", origin=LOCKED)


def _reason(findings: List[Finding], sev: str) -> str:
    return ";".join(f"{f.code}{(':' + f.key) if f.key else ''}" for f in findings if f.severity == sev)


def _halt(st: BreakerState, sev: str, reason: str, fdicts: tuple, now_ms: int) -> BreakerState:
    to = EMERGENCY_STOP if sev == SEV_EMERGENCY else TRADING_HALTED
    return replace(BreakerState(), state=to, since_ms=now_ms, severity=sev, reason=reason, findings=fdicts,
                   last_finding_ms=now_ms, tripped_ms=now_ms, origin=to, reset_ms=st.reset_ms, exited=st.exited)


def advance(st: BreakerState, findings: List[Finding], now_ms: int,
            cfg: CircuitConfig) -> Tuple[BreakerState, List[dict]]:
    """One evaluation cycle -> (new state, events). Halting states only escalate here (recovery is explicit)."""
    events: List[dict] = []
    sev = worst(findings)
    fdicts = tuple(f.to_dict() for f in findings)
    if st.state in HALT_STATES:
        if _SEV_RANK[sev] <= _SEV_RANK.get(st.severity, 0):
            return st, events
        if st.state == RECOVERY_CHECK and _SEV_RANK[sev] >= _SEV_RANK[SEV_CRITICAL] and sev != SEV_EMERGENCY:
            events.append({"event": "RECOVERY_FAILED", "state": LOCKED, "failed": _reason(findings, sev)})
            return replace(st, state=LOCKED, since_ms=now_ms, severity=sev, findings=fdicts, recovery=()), events
        if sev == SEV_EMERGENCY and st.state != EMERGENCY_STOP:
            events.append({"event": "ESCALATED", "state": EMERGENCY_STOP, "from": st.state, "severity": sev,
                           "reason": _reason(findings, sev), "findings": list(fdicts)})
            return replace(st, state=EMERGENCY_STOP, since_ms=now_ms, severity=sev, findings=fdicts,
                           reason=_reason(findings, sev) or st.reason, origin=EMERGENCY_STOP,
                           emergency_handled=False, recovery=()), events
        events.append({"event": "ESCALATED", "state": st.state, "severity": sev, "findings": list(fdicts)})
        return replace(st, severity=sev, findings=fdicts,
                       emergency_handled=st.emergency_handled and sev != SEV_EMERGENCY), events
    if _SEV_RANK[sev] >= _SEV_RANK[SEV_CRITICAL]:
        new = _halt(st, sev, _reason(findings, sev), fdicts, now_ms)
        events.append({"event": "TRIPPED", "state": new.state, "severity": sev, "reason": new.reason,
                       "findings": list(fdicts)})
        return new, events
    block = any(f.block for f in findings)
    if sev == SEV_WARNING:
        if st.state != WARNING:
            events.append({"event": "WARNING", "severity": sev, "findings": list(fdicts)})
        if block and not st.entry_block:
            events.append({"event": "ENTRY_BLOCK", "reason": ";".join(f.code for f in findings if f.block)})
        keep_block = st.entry_block and now_ms - st.last_block_ms < cfg.block_clear_sec * 1000
        new_block = block or keep_block
        if st.entry_block and not new_block:
            events.append({"event": "ENTRY_UNBLOCK"})
        return replace(st, state=WARNING, since_ms=st.since_ms if st.state == WARNING else now_ms, severity=sev,
                       reason=";".join(f.code for f in findings), findings=fdicts, last_finding_ms=now_ms,
                       entry_block=new_block, last_block_ms=now_ms if block else st.last_block_ms), events
    if st.state == WARNING:
        if st.entry_block and now_ms - st.last_block_ms >= cfg.block_clear_sec * 1000:
            events.append({"event": "ENTRY_UNBLOCK"})
            st = replace(st, entry_block=False)
        if now_ms - st.last_finding_ms >= cfg.warn_clear_sec * 1000:
            events.append({"event": "CLEARED"})
            return BreakerState(ARMED, now_ms, reset_ms=st.reset_ms, exited=st.exited), events
    return st, events


def manual_kill(st: BreakerState, who: str, why: str, now_ms: int) -> Tuple[BreakerState, dict]:
    """Dashboard / CLI kill switch: EMERGENCY_STOP, latched, records who / when / why."""
    man = tuple(sorted((("who", str(who)), ("why", str(why)), ("ts_ms", str(now_ms)))))
    ev = {"event": "MANUAL_KILL", "state": EMERGENCY_STOP, "from": st.state, "who": who, "why": why}
    if st.state == EMERGENCY_STOP:
        return replace(st, manual=man), ev
    new = replace(st, state=EMERGENCY_STOP, since_ms=now_ms, severity=SEV_EMERGENCY,
                  reason=f"MANUAL_KILL:{who}", origin=EMERGENCY_STOP, manual=man, recovery=(),
                  emergency_handled=False, tripped_ms=st.tripped_ms if st.state in HALT_STATES else now_ms)
    return new, ev


def authorised(cfg: CircuitConfig, who: str, why: str) -> Optional[str]:
    """None when the reset request may proceed, else the refusal reason."""
    if not str(who or "").strip():
        return "WHO_REQUIRED"
    if not str(why or "").strip():
        return "WHY_REQUIRED"
    if cfg.operators and str(who).strip().lower() not in cfg.operators:
        return "OPERATOR_NOT_AUTHORISED"
    return None


def request_recovery(st: BreakerState, who: str, why: str, now_ms: int,
                     cfg: CircuitConfig) -> Tuple[BreakerState, dict]:
    """Authorised recovery attempt: TRADING_HALTED / LOCKED -> RECOVERY_CHECK (checks run next)."""
    err = authorised(cfg, who, why)
    if err is None and st.state not in (TRADING_HALTED, LOCKED):
        err = f"NOT_RECOVERABLE_FROM_{st.state}"
    if err:
        return st, {"event": "RECOVERY_REFUSED", "state": st.state, "who": who, "why": why, "error": err}
    rec = tuple(sorted((("who", str(who)), ("why", str(why)), ("ts_ms", str(now_ms)))))
    return (replace(st, state=RECOVERY_CHECK, since_ms=now_ms, recovery=rec),
            {"event": "RECOVERY_REQUESTED", "state": RECOVERY_CHECK, "from": st.state, "who": who, "why": why})


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str = ""

    def to_dict(self) -> dict:
        return {"name": self.name, "ok": self.ok, "detail": self.detail}


def recovery_checks(cfg: CircuitConfig, *, pending_orders: int, recon_ok: Optional[bool], recon_detail: str,
                    feed_ok: bool, feed_detail: str, broker_ok: bool, basis_pnl: float, entries_today: int,
                    engines_ok: bool, engines_detail: str, active_critical: List[str]) -> List[Check]:
    """Spec §17.2.8 checklist before trading may resume."""
    budget = cfg.daily_loss_cap + min(basis_pnl, 0.0)
    return [
        Check("orders", pending_orders == 0, f"pending/unknown orders={pending_orders}"),
        Check("positions", recon_ok is True, recon_detail or ("not reconciled" if recon_ok is None else "")),
        Check("data_freshness", feed_ok, feed_detail),
        Check("broker_connectivity", broker_ok, "" if broker_ok else "broker records unavailable"),
        Check("risk_budget", cfg.daily_loss_cap <= 0 or budget > 0, f"remaining={budget:.0f} pnl={basis_pnl:.0f}"),
        Check("entries_budget", cfg.max_entries_per_day <= 0 or entries_today < cfg.max_entries_per_day,
              f"entries={entries_today} max={cfg.max_entries_per_day}"),
        Check("engine_health", engines_ok, engines_detail),
        Check("no_critical_findings", not active_critical, ";".join(active_critical)),
    ]


def evaluate_recovery(st: BreakerState, checks: List[Check], now_ms: int) -> Tuple[BreakerState, dict]:
    """RECOVERY_CHECK -> ARMED (all pass, records who / why) or LOCKED (lists the failed checks)."""
    rec = dict(st.recovery)
    cd = [c.to_dict() for c in checks]
    failed = [c.name for c in checks if not c.ok]
    if failed:
        return (replace(st, state=LOCKED, since_ms=now_ms, recovery=()),
                {"event": "RECOVERY_FAILED", "state": LOCKED, "failed": ",".join(failed), "checks": cd, **rec})
    return (BreakerState(ARMED, now_ms, reset_ms=now_ms),
            {"event": "RESET", "from": st.state, "state": ARMED, "halt_reason": st.reason, "checks": cd, **rec})


def reset(st: BreakerState, now_ms: int) -> Tuple[BreakerState, dict]:
    """Unconditional reset (tests / tooling only — the runner uses request_recovery + evaluate_recovery)."""
    return BreakerState(ARMED, now_ms, reset_ms=now_ms), {"event": "RESET", "from": st.state}


def progress(st: BreakerState, now_ms: int, recon_ok: Optional[bool], recon_detail: str = "") -> Tuple[BreakerState, List[dict]]:
    """
    Halt follow-through, after the emergency step and a broker reconciliation (recon_ok None = no
    broker view this cycle):
      TRADING_HALTED -> RECONCILING (check broker state)
      EMERGENCY_STOP (policy applied) -> RECONCILING
      RECONCILING -> TRADING_HALTED (clean; restore safe monitoring) | LOCKED (unresolved / critical origin)
      TRADING_HALTED -> LOCKED when a later reconciliation fails
    """
    ev: List[dict] = []
    s = st.state
    if s == TRADING_HALTED and not st.reconciled_ms:
        ev.append({"event": "RECONCILING", "state": RECONCILING, "from": s})
        st = replace(st, state=RECONCILING, since_ms=now_ms)
    elif s == EMERGENCY_STOP and st.emergency_handled:
        ev.append({"event": "RECONCILING", "state": RECONCILING, "from": s})
        st = replace(st, state=RECONCILING, since_ms=now_ms)
    elif s == TRADING_HALTED and recon_ok is False:
        ev.append({"event": "LOCKED", "state": LOCKED, "from": s, "reason": recon_detail or "RECONCILIATION_FAILED"})
        return replace(st, state=LOCKED, since_ms=now_ms, reconciled_ms=now_ms), ev
    if st.state == RECONCILING and recon_ok is not None:
        if recon_ok and st.origin == TRADING_HALTED:
            ev.append({"event": "RECONCILED", "state": TRADING_HALTED})
            return replace(st, state=TRADING_HALTED, since_ms=now_ms, reconciled_ms=now_ms), ev
        why = "CRITICAL_FAULT_REQUIRES_AUTHORISATION" if recon_ok else (recon_detail or "EXPOSURE_UNRESOLVED")
        ev.append({"event": "LOCKED", "state": LOCKED, "reason": why})
        return replace(st, state=LOCKED, since_ms=now_ms, reconciled_ms=now_ms), ev
    return st, ev


# ── 5. emergency protection ──────────────────────────────────────────────────
def should_emergency_exit(st: BreakerState) -> bool:
    return st.state == EMERGENCY_STOP and not st.emergency_handled


def emergency_action(cfg: CircuitConfig, exit_engine_ok: bool) -> str:
    """
    "EXIT" = close open positions under the emergency policy; "ALERT" = keep the normal exit engine
    managing them and page the operator. An alert-only response is never allowed to leave positions
    unmanaged: if the exit engine is down, it exits anyway.
    """
    if cfg.critical_fault_response == RESPONSE_EXIT or not exit_engine_ok:
        return "EXIT"
    return "ALERT"


def trade_exit_targets(findings: Iterable[Finding], already: Iterable[str] = ()) -> List[str]:
    """Per-trade loss cap breached: that position gets the emergency policy even without a full stop."""
    done = set(already)
    return sorted({f.key for f in findings if f.code == "TRADE_LOSS_CAP" and f.key and
                   _SEV_RANK.get(f.severity, 0) >= _SEV_RANK[SEV_CRITICAL]} - done)


def emergency_exit_requests(positions: List[dict], now_ms: int, default_mode: str,
                            reason: str = "CIRCUIT_BREAKER") -> List[Dict[str, str]]:
    """md:exec:exit_request payloads (shape of app.trade_journal.exit_request) for positions not already exiting."""
    out = []
    for p in positions:
        if p.get("exit_pending") or _f(p.get("qty")) <= 0:
            continue
        out.append({
            "trade_id": str(p.get("trade_id") or ""), "tradingsymbol": str(p.get("tradingsymbol") or ""),
            "symbol": str(p.get("symbol") or ""), "qty": str(p.get("qty")),
            "orig_qty": str(p.get("orig_qty") or p.get("qty")), "lot_size": str(p.get("lot_size") or ""),
            "reason": reason, "limit_floor": "", "bid": "",
            "exec_mode": str(p.get("exec_mode") or default_mode), "ts_ms": str(now_ms),
        })
    return out


# ── 7. alerts ────────────────────────────────────────────────────────────────
_ALERT_LEVEL = {"TRIPPED": "CRITICAL", "ESCALATED": "CRITICAL", "MANUAL_KILL": "URGENT", "LOCKED": "CRITICAL",
                "RECOVERY_FAILED": "CRITICAL", "RESET": "INFO", "RECOVERY_REQUESTED": "INFO",
                "RECOVERY_REFUSED": "WARNING", "WARNING": "WARNING", "ENTRY_BLOCK": "WARNING",
                "RECONCILING": "INFO", "RECONCILED": "INFO", "CLEARED": "INFO", "ENTRY_UNBLOCK": "INFO",
                "RESTART_STILL_HALTED": "CRITICAL", "OPERATOR_INTERVENTION": "URGENT",
                "EMERGENCY_EXIT_PUBLISHED": "URGENT", "EMERGENCY_EXIT_SHADOW": "URGENT",
                "TRADE_EXIT_PUBLISHED": "URGENT", "TRADE_EXIT_SHADOW": "URGENT", "CANCEL_UNCONFIRMED": "URGENT"}


def alert_for(ev: dict, state: str, now_ms: int) -> Optional[Dict[str, str]]:
    """md:alerts payload for a breaker event (None for events that need no operator attention)."""
    kind = str(ev.get("event") or "")
    level = _ALERT_LEVEL.get(kind)
    if level is None:
        return None
    if kind == "ESCALATED" and ev.get("severity") == SEV_EMERGENCY:
        level = "URGENT"
    msg = ev.get("reason") or ev.get("failed") or ev.get("why") or ev.get("error") or ev.get("severity") or ""
    return {"source": "circuit_breaker", "level": level, "code": kind, "state": state,
            "message": str(msg)[:500], "who": str(ev.get("who") or ""),
            "trade_id": ",".join(ev.get("positions") or []) if isinstance(ev.get("positions"), list) else "",
            "ts_ms": str(now_ms)}
