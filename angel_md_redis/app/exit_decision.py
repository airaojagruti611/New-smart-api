"""
app/exit_decision.py
───────────────────────
Exit Order Module (spec "16. Exit Order Module") — the exit DECISION engine for
an open long-option position. It decides WHEN to exit; the Order Executor
(app/order_executor/exit_engine.py) decides HOW. Never places orders, never
opens a position.

Seven independent detectors, all evaluated on every tick:
  1 fixed_stop()      premium <= the Risk-Management SL (ICARE stop price)        HARD
  2 trailing_stop()   Module 18 stop (md:tsl:state); when the engine is down a
                      fallback H x (1 - trail_fallback_pct) once H clears it       HARD
                      A hit exits AT ONCE (spec cond. 1); Module 18's
                      confirmation step is opt-in (TSL_CONFIRM_EXIT=1)
  3 fibonacci()       entry = 1.0, high = 0.0:  F = H - (H - E) x level (0.236)
                      exit when the BID trades below F on fib_confirm_ticks
                      consecutive fresh ticks (an isolated bad print never exits)
  4 spread()          spread % = (ask - bid) / mid x 100 on the HELD contract;
                      wide = > max_spread_pct AND >= widen_mult x entry spread,
                      exit once it persists spread_persist_sec (doubled while
                      the underlying moves sharply). Severe (bids vanished,
                      >= spread_emergency_pct, md:optexit EXIT_NOW /
                      ALREADY_TRAPPED, liquidity score band RED, wide + bid
                      qty < held qty) -> flagged at
                      once, exit on the 2nd tick with execution_policy EMERGENCY
  5 flow_oi()         persistent adverse order flow + price weakness + OI
                      evidence. Strike OI (option premium down with OI up /
                      down) and the underlying build-up (futures when published,
                      else the option-chain vote) are kept as SEPARATE evidence
  6 greeks()          delta decay, IV crush, theta burden
                        |theta/day| x holding days / premium x 100
                      (intraday: minutes left / 1440 — theta is per calendar day,
                      see option_pricing.py). DISABLED on stale Greeks; theta
                      alone only warns; an exit needs trend or flow adverse too
  7 exhaustion()      multi-signal count (EMA, Supertrend, lower highs / higher
                      lows, stall, intensity drop, direction, imbalance, delta,
                      composite) >= exhaustion_signals -> exit, one less -> warning

aggregate()  priority SL > TSL > Fib > spread > flow > Greeks > exhaustion.
  Hard stops bypass all confirmation; Fib and spread exit on their own rule;
  the soft group (flow / Greeks / exhaustion) exits when at least one is EXIT
  and EXIT + WARNING >= confirm_signals (independent signals). Every detector
  runs every tick — the priority only picks the primary reason, it never delays.

build_command()  ONE EXIT_POSITION command per position (ExitState.command_ms
dedups); the journal acts on the decision (EXIT_ENGINE_MODE=active) and keeps
the snapshot + secondary triggers on the closed-trade record.

Missing / stale inputs are None. A stale quote disables the price rules and
raises the DATA_STALE alert (the journal's TIME / EOD exits still apply);
stale_exit_sec > 0 turns a long outage into an exit.

No I/O here — Redis wiring lives in run_exit_engine.py.
"""

from __future__ import annotations

import datetime as dt
import json
import os
from dataclasses import asdict, dataclass, field, replace
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from .probability_engine import intensity_score, normalize_side

# ── Reason codes (priority order) ──────────────────────────────────────

FIXED_STOP = "FIXED_STOP_HIT"
TRAILING_STOP = "TRAILING_STOP_HIT"
SPREAD = "SPREAD_DETERIORATION"
FLOW_OI = "SELLING_PRESSURE_ADVERSE_OI"
GREEKS = "GREEKS_DETERIORATION"
EXHAUSTION = "TREND_EXHAUSTION"
DATA_STALE = "MARKET_DATA_STALE"

EXIT, WARNING, NONE, DISABLED = "EXIT", "WARNING", "NONE", "DISABLED"

# Journal exit_reason codes kept backward compatible (stats / Module 18 read them).
JOURNAL_REASON = {FIXED_STOP: "SL", TRAILING_STOP: "TRAILING_STOP"}

# Option-premium build-ups that hurt a LONG holder of that contract (price down).
ADVERSE_STRIKE_BUILDUPS = frozenset({"SHORT_BUILDUP", "LONG_UNWINDING"})
BEARISH_BUILDUPS = frozenset({"SHORT_BUILDUP", "LONG_UNWINDING"})
BULLISH_BUILDUPS = frozenset({"LONG_BUILDUP", "SHORT_COVERING"})


def fib_reason(level: float) -> str:
    """0.236 -> FIBONACCI_0236_BREACH (spec name); 0.382 -> FIBONACCI_0382_BREACH."""
    return f"FIBONACCI_{int(round(level * 1000)):04d}_BREACH"


def fib_key(level: float) -> str:
    return f"fibonacci_{int(round(level * 1000)):04d}_price"


# ── Policy ─────────────────────────────────────────────────────────────

def _env_f(env: Mapping[str, str], name: str, default: float) -> float:
    try:
        return float(env.get(name, "") or default)
    except ValueError:
        return default


@dataclass(frozen=True)
class ExitPolicy:
    """Spec §4 prototype: Fib 0.236 · spread 1.0 % · confirmation 2 · intraday."""
    mode: str = "shadow"                 # shadow: decide + record only; active: the journal exits on it
    trading_mode: str = "intraday"       # intraday / overnight (theta holding horizon)
    tsl_confirm: bool = False            # cond. 1: a TSL hit exits without confirmation
    trail_fallback_pct: float = 6.0      # spec trailing distance when Module 18 is down (0 = off)
    fib_level: float = 0.236
    fib_min_gain_pct: float = 5.0        # Fib arms once H >= E x (1 + this); 0 = from the first uptick
    fib_confirm_ticks: int = 2
    price_basis: str = "bid"             # bid (what a long can sell into) / ltp
    max_spread_pct: float = 1.0
    spread_widen_mult: float = 2.0
    spread_emergency_pct: float = 5.0
    spread_persist_sec: float = 10.0
    sharp_move_pct: float = 0.3          # underlying move per evaluation that doubles spread persistence
    confirm_signals: int = 2             # soft group: independent adverse signals required
    flow_persist_evals: int = 2
    premium_weak_pct: float = 3.0        # held contract weakening: price this far below its high
    exhaustion_signals: int = 3
    stall_sec: float = 300.0
    intensity_drop_pts: float = 25.0
    direction_drop: float = 0.3
    ema_weak_bars: int = 3
    delta_decline_pct: float = 20.0      # exhaustion: |delta| off its peak
    delta_drop_pct: float = 30.0         # Greeks: |delta| off the entry delta
    iv_drop_pct: float = 10.0            # Greeks: IV crush relative to entry IV
    theta_burden_max_pct: float = 5.0
    cost_pct: float = 0.5                # round-trip costs, % of premium (theta vs move check)
    overnight_hold_days: float = 1.0
    stale_exit_sec: float = 0.0          # 0 = alert only
    liquidity_red_confirm: int = 2       # consecutive RED liquidity evals before RED is severe
    greeks_exit_readiness: float = 70.0  # Module 9 exit_readiness (0-100) that counts as a regime vote (CE); 0 = off

    @staticmethod
    def from_env(env: Optional[Mapping[str, str]] = None) -> "ExitPolicy":
        e = os.environ if env is None else env
        d = ExitPolicy()
        f = lambda name, default: _env_f(e, name, default)   # noqa: E731
        return ExitPolicy(
            mode=str(e.get("EXIT_ENGINE_MODE", d.mode) or d.mode).strip().lower(),
            trading_mode=str(e.get("EXIT_TRADING_MODE", d.trading_mode) or d.trading_mode).strip().lower(),
            tsl_confirm=str(e.get("TSL_CONFIRM_EXIT", "0")).strip() == "1",
            trail_fallback_pct=f("EXIT_TRAIL_FALLBACK_PCT", d.trail_fallback_pct),
            fib_level=f("EXIT_FIB_LEVEL", d.fib_level),
            fib_min_gain_pct=f("EXIT_FIB_MIN_GAIN_PCT", d.fib_min_gain_pct),
            fib_confirm_ticks=int(f("EXIT_FIB_CONFIRM_TICKS", d.fib_confirm_ticks)),
            price_basis=str(e.get("EXIT_PRICE_BASIS", d.price_basis) or d.price_basis).strip().lower(),
            max_spread_pct=f("EXIT_MAX_SPREAD_PCT", d.max_spread_pct),
            spread_widen_mult=f("EXIT_SPREAD_WIDEN_MULT", d.spread_widen_mult),
            spread_emergency_pct=f("EXIT_SPREAD_EMERGENCY_PCT", d.spread_emergency_pct),
            spread_persist_sec=f("EXIT_SPREAD_PERSIST_SEC", d.spread_persist_sec),
            sharp_move_pct=f("EXIT_SHARP_MOVE_PCT", d.sharp_move_pct),
            confirm_signals=int(f("EXIT_CONFIRM_SIGNALS", d.confirm_signals)),
            flow_persist_evals=int(f("EXIT_FLOW_PERSIST_EVALS", d.flow_persist_evals)),
            premium_weak_pct=f("EXIT_PREMIUM_WEAK_PCT", d.premium_weak_pct),
            exhaustion_signals=int(f("EXIT_EXHAUSTION_SIGNALS", d.exhaustion_signals)),
            stall_sec=f("EXIT_STALL_SEC", d.stall_sec),
            intensity_drop_pts=f("EXIT_INTENSITY_DROP_PTS", d.intensity_drop_pts),
            direction_drop=f("EXIT_DIRECTION_DROP", d.direction_drop),
            ema_weak_bars=int(f("EXIT_EMA_WEAK_BARS", d.ema_weak_bars)),
            delta_decline_pct=f("EXIT_DELTA_DECLINE_PCT", d.delta_decline_pct),
            delta_drop_pct=f("EXIT_DELTA_DROP_PCT", d.delta_drop_pct),
            iv_drop_pct=f("EXIT_IV_DROP_PCT", d.iv_drop_pct),
            theta_burden_max_pct=f("EXIT_THETA_BURDEN_MAX_PCT", d.theta_burden_max_pct),
            cost_pct=f("EXIT_COST_PCT", d.cost_pct),
            overnight_hold_days=f("EXIT_OVERNIGHT_HOLD_DAYS", d.overnight_hold_days),
            stale_exit_sec=f("EXIT_STALE_EXIT_SEC", d.stale_exit_sec),
            liquidity_red_confirm=int(f("EXIT_LIQUIDITY_RED_CONFIRM", d.liquidity_red_confirm)),
            greeks_exit_readiness=f("EXIT_GREEKS_EXIT_READINESS", d.greeks_exit_readiness),
        )

    def to_dict(self) -> dict:
        return asdict(self)


# ── Inputs / state / results ───────────────────────────────────────────

@dataclass(frozen=True)
class ExitInputs:
    """Everything read at one moment. None = missing or stale (the runner checks ages)."""
    now_ms: int
    bid: Optional[float] = None                  # fresh quote of the HELD contract
    ask: Optional[float] = None
    ltp: Optional[float] = None
    bid_qty: Optional[float] = None
    bids_vanished: bool = False                  # ask quoted, no bid (fresh)
    optexit_status: Optional[str] = None         # md:optexit NONE/WATCH/WARNING/EXIT_NOW/ALREADY_TRAPPED
    liquidity_band: Optional[str] = None         # md:liquidity:score GREEN/YELLOW/ORANGE/RED (held contract)
    liquidity_red_streak: Optional[int] = None   # consecutive RED evals (None = older worker: RED counts at once)
    spot: Optional[float] = None
    # Module 18 (None when md:tsl:state is missing / stale)
    tsl_stop: Optional[float] = None
    tsl_activated: Optional[bool] = None
    tsl_status: Optional[str] = None
    tsl_highest: Optional[float] = None
    tsl_pct: Optional[float] = None
    # order flow / volume
    contract_imbalance: Optional[str] = None     # BULLISH / BEARISH / NEUTRAL (book of the held contract)
    contract_flow_bias: Optional[str] = None     # UP / DOWN / NEUTRAL (aggressor flow on the contract)
    und_flow_bias: Optional[str] = None
    und_imbalance: Optional[str] = None
    volume_signal: Optional[str] = None
    volume_surge: bool = False
    # OI
    strike_oi_buildup: Optional[str] = None      # md:oi:latest:{TSYM} — option-strike classification
    und_buildup: Optional[str] = None            # underlying futures (or option-chain vote)
    und_buildup_source: str = ""                 # FUTURES / OPTION_CHAIN
    # trend
    em_pct: Optional[float] = None               # expected move, percent of spot
    em_confidence: Optional[float] = None
    direction_score: Optional[float] = None      # -1..+1, bullish +
    st_bias: Optional[str] = None                # CALL / PUT / NEUTRAL
    ema9: Optional[float] = None
    ema26: Optional[float] = None
    ema_bar_ts_ms: Optional[int] = None
    composite_score: Optional[float] = None      # -1..+1, bullish +
    volume_weak_ce: Optional[bool] = None        # md:exit:volume_weakening exit_ce / exit_pe
    volume_weak_pe: Optional[bool] = None
    greeks_regime: Optional[str] = None          # md:greeks:regime ACCUMULATION / MARKUP / DISTRIBUTION / MARKDOWN
    greeks_exit_readiness: Optional[float] = None  # md:greeks:regime exit_readiness 0-100 (calls rolling over)
    und_swing_highs: Tuple[float, ...] = ()      # confirmed swings since entry, oldest first
    und_swing_lows: Tuple[float, ...] = ()
    # Greeks of the HELD contract (None when stale -> Greeks rule disabled)
    greeks_fresh: bool = False
    delta: Optional[float] = None
    gamma: Optional[float] = None
    theta: Optional[float] = None                # per calendar day
    vega: Optional[float] = None
    iv: Optional[float] = None
    hold_minutes_left: Optional[float] = None    # intraday: to EOD / time stop


@dataclass(frozen=True)
class ExitState:
    """Per-position memory (md:exit:state:{trade_id})."""
    trade_id: str
    high: float                                  # high-water mark, never lowered
    entry_spread_pct: Optional[float] = None
    entry_delta: Optional[float] = None
    peak_delta: Optional[float] = None
    entry_iv: Optional[float] = None
    entry_direction: Optional[float] = None
    peak_intensity: Optional[float] = None
    fib_breach_n: int = 0
    spread_since_ms: Optional[int] = None
    spread_n: int = 0
    flow_streak: int = 0
    und_best: Optional[float] = None
    und_best_ms: Optional[int] = None
    last_spot: Optional[float] = None
    ema_gaps: List[list] = field(default_factory=list)    # [[bar_ts_ms, ema9 - ema26], ...]
    quote_stale_since_ms: Optional[int] = None
    command_ms: int = 0                          # EXIT_POSITION sent (0 = not yet)
    exit_id: str = ""

    def to_dict(self) -> dict:
        return asdict(self)

    @staticmethod
    def from_dict(d: dict) -> "ExitState":
        return ExitState(**{k: d[k] for k in ExitState.__dataclass_fields__ if k in d})


@dataclass(frozen=True)
class Signal:
    reason: str
    status: str = NONE                           # EXIT / WARNING / NONE / DISABLED
    price: Optional[float] = None                # the level (stop / Fib) when there is one
    evidence: Tuple[str, ...] = ()
    detail: Dict[str, object] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {"status": self.status, "price": self.price, "evidence": list(self.evidence), **self.detail}


@dataclass(frozen=True)
class ExitDecision:
    should_exit: bool
    primary_reason: str
    triggered_reasons: Tuple[str, ...]
    warnings: Tuple[str, ...]
    urgency: str                                 # HIGH / MEDIUM / LOW / ""
    execution_policy: str                        # NORMAL / EMERGENCY
    current_price: Optional[float]
    high: float
    fixed_stop: Optional[float]
    trailing_stop: Optional[float]
    effective_stop: Optional[float]
    fib_level: float
    fib_price: Optional[float]
    alerts: Tuple[str, ...]
    signals: Dict[str, Signal]

    def to_dict(self) -> dict:
        out = {k: v for k, v in asdict(self).items() if k != "signals"}
        out["triggered_reasons"] = list(self.triggered_reasons)
        out["warnings"] = list(self.warnings)
        out["alerts"] = list(self.alerts)
        out["signals"] = {k: s.to_dict() for k, s in self.signals.items()}
        return out


def _f(v, default: Optional[float] = None) -> Optional[float]:
    try:
        if v is None or v == "":
            return default
        return float(v)
    except (TypeError, ValueError):
        return default


def _sgn(side: str) -> float:
    return -1.0 if normalize_side(side) == "PE" else 1.0


def _up(v: Optional[str]) -> str:
    return (v or "").strip().upper()


def new_state(pos, inp: Optional[ExitInputs] = None) -> ExitState:
    """First evaluation of a position: entry spread / delta / IV from ICARE's context, else first seen."""
    ctx = getattr(pos, "context", None) or {}
    high = max(float(pos.entry_premium), float(getattr(pos, "max_premium", None) or 0.0))
    delta = _f(ctx.get("delta"))
    return ExitState(
        trade_id=pos.trade_id,
        high=round(high, 4),
        entry_spread_pct=_f(ctx.get("spread_pct")),
        entry_delta=abs(delta) if delta is not None else None,
        entry_iv=_f(ctx.get("iv")),
    )


# ── Fibonacci helpers ──────────────────────────────────────────────────

FIB_TABLE = (1.0, 0.786, 0.618, 0.5, 0.382, 0.236, 0.0)


def fib_price(entry: float, high: float, level: float) -> float:
    """F = H - (H - E) x level  (entry = 1.0, high = 0.0)."""
    return round(high - (high - entry) * level, 4)


def fib_retracement_levels(entry: float, high: float, levels: Sequence[float] = FIB_TABLE) -> Dict[str, float]:
    """Spec table: entry 100, high 150 -> 0.236 = 138.20, 0.382 = 130.90, ..."""
    return {f"{lv:.3f}": round(fib_price(entry, high, lv), 2) for lv in levels}


def spread_pct(bid: Optional[float], ask: Optional[float]) -> Optional[float]:
    """(ask - bid) / ((ask + bid) / 2) x 100."""
    if bid is None or ask is None or bid <= 0 or ask <= 0 or ask < bid:
        return None
    return round((ask - bid) / ((ask + bid) / 2.0) * 100.0, 4)


def theta_burden_pct(theta_per_day: Optional[float], holding_days: Optional[float],
                     premium: Optional[float]) -> Optional[float]:
    """|theta per day| x expected holding days / current premium x 100 (an approximation)."""
    if theta_per_day is None or holding_days is None or not premium or premium <= 0:
        return None
    return round(abs(theta_per_day) * max(holding_days, 0.0) / premium * 100.0, 4)


def holding_days(policy: ExitPolicy, minutes_left: Optional[float]) -> Optional[float]:
    """Intraday: the expected REMAINING hold (minutes / 1440, theta is per calendar day)."""
    if policy.trading_mode == "overnight":
        return policy.overnight_hold_days
    if minutes_left is None:
        return None
    return max(minutes_left, 0.0) / 1440.0


def _price(inp: ExitInputs, policy: ExitPolicy) -> Optional[float]:
    if policy.price_basis == "ltp" and inp.ltp and inp.ltp > 0 and inp.bid is not None:
        return inp.ltp
    return inp.bid if inp.bid and inp.bid > 0 else None


# ── Detectors ──────────────────────────────────────────────────────────

def fixed_stop(pos, inp: ExitInputs, policy: ExitPolicy) -> Signal:
    """Cond. 7: SL = E(1 - s) from Risk Management — read, never widened."""
    sl = _f(pos.sl_premium)
    px = _price(inp, policy)
    if px is None:
        return Signal(FIXED_STOP, DISABLED, sl, ("QUOTE_STALE",))
    if sl is not None and px <= sl:
        return Signal(FIXED_STOP, EXIT, sl, ("PRICE_AT_OR_BELOW_SL",))
    return Signal(FIXED_STOP, NONE, sl)


def trailing_stop(pos, st: ExitState, inp: ExitInputs, policy: ExitPolicy) -> Signal:
    """
    Cond. 1: TSL = H x (1 - r). Module 18 owns r (dynamic) and its ratchet; when its
    state is missing / stale the fallback trail uses trail_fallback_pct once the high
    clears it (never below the fixed SL, never lowered: H never falls).
    """
    px = _price(inp, policy)
    entry = float(pos.entry_premium)
    if inp.tsl_stop is not None:
        source = "ENGINE"
        stop = inp.tsl_stop if inp.tsl_activated else None
        pct = inp.tsl_pct
        engine_exit = _up(inp.tsl_status) == "EXIT"
    else:
        source = "FALLBACK"
        pct = policy.trail_fallback_pct
        armed = pct > 0 and st.high >= entry * (1.0 + pct / 100.0)
        stop = round(st.high * (1.0 - pct / 100.0), 4) if armed else None
        engine_exit = False
    if stop is not None:
        stop = round(max(stop, _f(pos.sl_premium, 0.0) or 0.0), 4)
    detail = {"source": source, "tsl_pct": pct, "high": st.high}
    if engine_exit:
        return Signal(TRAILING_STOP, EXIT, stop, ("ENGINE_EXIT",), detail)
    if stop is None:
        return Signal(TRAILING_STOP, NONE if px is not None else DISABLED, None, (), detail)
    if px is None:
        return Signal(TRAILING_STOP, DISABLED, stop, ("QUOTE_STALE",), detail)
    if px <= stop:
        if policy.tsl_confirm and source == "ENGINE":
            return Signal(TRAILING_STOP, WARNING, stop, ("BREACH_AWAITING_CONFIRMATION",), detail)
        return Signal(TRAILING_STOP, EXIT, stop, ("PRICE_AT_OR_BELOW_TSL",), detail)
    return Signal(TRAILING_STOP, NONE, stop, (), detail)


def fibonacci(pos, st: ExitState, inp: ExitInputs, policy: ExitPolicy) -> Tuple[Signal, int]:
    """Cond. 2: exit below H - (H - E) x level on fib_confirm_ticks consecutive fresh ticks."""
    reason = fib_reason(policy.fib_level)
    entry = float(pos.entry_premium)
    level = fib_price(entry, st.high, policy.fib_level)
    armed = st.high > entry and st.high >= entry * (1.0 + policy.fib_min_gain_pct / 100.0)
    detail = {"level": policy.fib_level, "high": st.high, "entry": entry, "armed": armed}
    px = _price(inp, policy)
    if not armed:
        return Signal(reason, NONE, level if st.high > entry else None, (), detail), 0
    if px is None:
        # stale tick: neither counts nor resets the breach run
        return Signal(reason, DISABLED, level, ("QUOTE_STALE",), detail), st.fib_breach_n
    if px < level:
        n = st.fib_breach_n + 1
        detail["breach_ticks"] = n
        if n >= max(policy.fib_confirm_ticks, 1):
            return Signal(reason, EXIT, level, ("PRICE_BELOW_FIB",), detail), n
        return Signal(reason, WARNING, level, ("PRICE_BELOW_FIB_UNCONFIRMED",), detail), n
    return Signal(reason, NONE, level, (), detail), 0


def spread(pos, st: ExitState, inp: ExitInputs, policy: ExitPolicy) -> Tuple[Signal, Optional[int], int]:
    """Cond. 3 on the held contract. Returns (signal, wide_since_ms, consecutive wide ticks)."""
    sp = spread_pct(inp.bid, inp.ask)
    opt = _up(inp.optexit_status)
    entry_sp = st.entry_spread_pct
    liq = _up(inp.liquidity_band)
    detail: Dict[str, object] = {"spread_pct": sp, "entry_spread_pct": entry_sp, "bid_qty": inp.bid_qty,
                                 "optexit_status": opt or None, "liquidity_band": liq or None,
                                 "execution_policy": "NORMAL"}
    if sp is None and not inp.bids_vanished:
        return Signal(SPREAD, DISABLED, None, ("QUOTE_STALE",), detail), None, 0
    ev: List[str] = []
    wide = sp is not None and sp > policy.max_spread_pct and (
        not entry_sp or entry_sp <= 0 or sp >= entry_sp * policy.spread_widen_mult)
    if wide:
        ev.append("SPREAD_WIDE")
    thin = inp.bid_qty is not None and inp.bid_qty < float(pos.qty)
    if thin:
        ev.append("BID_QTY_BELOW_POSITION")
    severe_ev = []
    if inp.bids_vanished:
        severe_ev.append("BIDS_VANISHED")
    if sp is not None and sp >= policy.spread_emergency_pct:
        severe_ev.append("SPREAD_EMERGENCY")
    if opt in ("EXIT_NOW", "ALREADY_TRAPPED"):
        severe_ev.append(f"OPTEXIT_{opt}")
    red_unconfirmed = False
    if liq == "RED":
        # Liquidity Score brief: "Red -> if already in, exit immediately regardless of P&L".
        # Only once RED held for liquidity_red_confirm separate liquidity evals (~3 s each):
        # one bad refresh must not dump the position.
        streak = inp.liquidity_red_streak
        detail["liquidity_red_streak"] = streak
        if streak is None or streak >= max(policy.liquidity_red_confirm, 1):
            severe_ev.append("LIQUIDITY_RED")
        else:
            red_unconfirmed = True
            ev.append("LIQUIDITY_RED_UNCONFIRMED")
    if wide and thin:
        severe_ev.append("WIDE_AND_THIN")
    severe = bool(severe_ev)
    ev += severe_ev
    if opt == "WARNING":
        ev.append("OPTEXIT_WARNING")
    if not (wide or severe):
        status = WARNING if (opt == "WARNING" or red_unconfirmed) else NONE
        return Signal(SPREAD, status, None, tuple(ev), detail), None, 0
    since = st.spread_since_ms if st.spread_since_ms is not None else inp.now_ms
    n = st.spread_n + 1
    sharp = (inp.spot is not None and st.last_spot and
             abs(inp.spot - st.last_spot) / st.last_spot * 100.0 >= policy.sharp_move_pct)
    need_ms = policy.spread_persist_sec * 1000.0 * (2.0 if sharp else 1.0)
    detail.update(wide_since_ms=since, wide_ticks=n, sharp_underlying_move=bool(sharp))
    if severe:
        detail["execution_policy"] = "EMERGENCY"
        # flag immediately; one anomalous quote never exits on its own
        return Signal(SPREAD, EXIT if n >= 2 else WARNING, None, tuple(ev), detail), since, n
    if n >= 2 and inp.now_ms - since >= need_ms:
        return Signal(SPREAD, EXIT, None, tuple(ev + ["PERSISTENT"]), detail), since, n
    return Signal(SPREAD, WARNING, None, tuple(ev), detail), since, n


def flow_oi(pos, st: ExitState, inp: ExitInputs, policy: ExitPolicy) -> Tuple[Signal, int]:
    """
    Cond. 4. Selling the HELD contract is adverse for CE and PE alike; the underlying
    is side-aligned (bearish hurts a CE, bullish a PE). Exit = persistent pressure
    + price weakness + OI evidence; pressure alone is a warning.
    """
    sgn = _sgn(pos.side)
    pe = sgn < 0
    pressure: List[str] = []
    if _up(inp.contract_imbalance) == "BEARISH":
        pressure.append("CONTRACT_BOOK_SELLING")
    if _up(inp.contract_flow_bias) == "DOWN":
        pressure.append("CONTRACT_AGGRESSIVE_SELLING")
    if _up(inp.und_flow_bias) == ("UP" if pe else "DOWN"):
        pressure.append("UNDERLYING_FLOW_ADVERSE")
    vol = _up(inp.volume_signal)
    if vol and ("BULLISH" if pe else "BEARISH") in vol:
        pressure.append("VOLUME_ADVERSE")
    streak = st.flow_streak + 1 if pressure else 0

    price_ev: List[str] = []
    if inp.spot is not None and pos.entry_spot:
        if (inp.spot - float(pos.entry_spot)) * sgn < 0:
            price_ev.append("UNDERLYING_AGAINST")
    px = _price(inp, policy)
    if px is not None and st.high > 0 and px < st.high * (1.0 - policy.premium_weak_pct / 100.0):
        price_ev.append("PREMIUM_WEAKENING")

    oi_ev: List[str] = []
    strike_adverse = _up(inp.strike_oi_buildup) in ADVERSE_STRIKE_BUILDUPS
    if strike_adverse:
        oi_ev.append(f"STRIKE_{_up(inp.strike_oi_buildup)}")
    und_b = _up(inp.und_buildup)
    und_adverse = und_b in (BULLISH_BUILDUPS if pe else BEARISH_BUILDUPS)
    if und_adverse:
        oi_ev.append(f"UNDERLYING_{und_b}:{inp.und_buildup_source or 'UNKNOWN'}")

    detail = {"pressure_streak": streak, "strike_oi_buildup": inp.strike_oi_buildup,
              "underlying_buildup": inp.und_buildup, "underlying_buildup_source": inp.und_buildup_source or None}
    ev = tuple(pressure + price_ev + oi_ev)
    if streak >= max(policy.flow_persist_evals, 1) and price_ev and oi_ev:
        return Signal(FLOW_OI, EXIT, None, ev, detail), streak
    if pressure:
        return Signal(FLOW_OI, WARNING, None, ev, detail), streak
    return Signal(FLOW_OI, NONE, None, ev, detail), streak


def _ema_gaps(st: ExitState, inp: ExitInputs) -> List[list]:
    gaps = [list(g) for g in st.ema_gaps]
    if inp.ema9 is None or inp.ema26 is None or inp.ema_bar_ts_ms is None:
        return gaps
    gap, ts = inp.ema9 - inp.ema26, int(inp.ema_bar_ts_ms)
    if gaps and int(gaps[-1][0]) == ts:
        gaps[-1] = [ts, gap]
    elif not gaps or ts > int(gaps[-1][0]):
        gaps.append([ts, gap])
    return gaps[-10:]


def exhaustion(pos, st: ExitState, inp: ExitInputs, policy: ExitPolicy,
               gaps: Sequence[Sequence[float]], intensity: Optional[float]) -> Signal:
    """Cond. 5: multi-signal; missing inputs do not count (this is profit protection)."""
    sgn = _sgn(pos.side)
    pe = sgn < 0
    sig: Dict[str, Optional[bool]] = {}
    side_gaps = [float(g[1]) * sgn for g in gaps]
    if side_gaps:
        n = max(policy.ema_weak_bars, 2)
        tail = side_gaps[-n:]
        shrinking = len(tail) >= n and all(tail[i] > tail[i + 1] for i in range(len(tail) - 1))
        sig["ema_momentum_weak"] = side_gaps[-1] <= 0 or shrinking
    else:
        sig["ema_momentum_weak"] = None
    stb = _up(inp.st_bias)
    sig["supertrend_reversal"] = (stb == ("CALL" if pe else "PUT")) if stb else None
    swings = list(inp.und_swing_lows if pe else inp.und_swing_highs)
    if len(swings) >= 2:
        sig["structure_failing"] = (swings[-1] > swings[-2]) if pe else (swings[-1] < swings[-2])
    else:
        sig["structure_failing"] = None
    if st.und_best_ms is not None:
        sig["no_follow_through"] = inp.now_ms - st.und_best_ms >= policy.stall_sec * 1000.0
    else:
        sig["no_follow_through"] = None
    if intensity is not None and st.peak_intensity is not None:
        sig["intensity_falling"] = st.peak_intensity - intensity >= policy.intensity_drop_pts
    else:
        sig["intensity_falling"] = None
    if inp.direction_score is not None:
        aligned = inp.direction_score * sgn
        dropped = st.entry_direction is not None and st.entry_direction * sgn - aligned >= policy.direction_drop
        sig["direction_weak"] = aligned < 0 or dropped
    else:
        sig["direction_weak"] = None
    if inp.composite_score is not None:
        sig["composite_weak"] = inp.composite_score * sgn < 0
    else:
        sig["composite_weak"] = None
    imb = _up(inp.und_imbalance)
    sig["imbalance_weak"] = (imb == ("BULLISH" if pe else "BEARISH")) if imb else None
    vw = inp.volume_weak_pe if pe else inp.volume_weak_ce
    sig["volume_weakening"] = vw
    gr = _up(inp.greeks_regime)
    # long CE fades in DISTRIBUTION / MARKDOWN; long PE fades only in MARKUP.
    # ACCUMULATION is direction-less "quiet building" (spec), not a bullish regime,
    # so it is no longer a vote against puts (it was ~89 % of the day before the
    # 2026-12-04 recalibration -> PE positions carried a near-permanent exit vote).
    regime_adv = (gr in (("MARKUP",) if pe else ("DISTRIBUTION", "MARKDOWN"))) if gr else None
    # Module 9 exit_readiness (delta rolling over + IV crush + theta acceleration, measured on
    # the ATM CALL) joins the SAME vote for a long CE — never a vote of its own, so it cannot
    # double-count with a DISTRIBUTION label or exit alone.
    er = _f(inp.greeks_exit_readiness)
    ready = (not pe and policy.greeks_exit_readiness > 0 and er is not None
             and er >= policy.greeks_exit_readiness)
    if ready:
        regime_adv = True
    sig["greeks_regime_adverse"] = regime_adv
    if inp.greeks_fresh and inp.delta is not None and st.peak_delta:
        sig["delta_declining"] = abs(inp.delta) <= st.peak_delta * (1.0 - policy.delta_decline_pct / 100.0)
    else:
        sig["delta_declining"] = None

    hits = tuple(k for k, v in sig.items() if v)
    need = max(policy.exhaustion_signals, 1)
    detail = {"count": len(hits), "required": need, "intensity": intensity, "peak_intensity": st.peak_intensity,
              "missing": [k for k, v in sig.items() if v is None],
              "greeks_exit_readiness": er, "exit_readiness_vote": bool(ready)}
    if len(hits) >= need:
        return Signal(EXHAUSTION, EXIT, None, hits, detail)
    if hits and len(hits) >= max(need - 1, 1):
        return Signal(EXHAUSTION, WARNING, None, hits, detail)
    return Signal(EXHAUSTION, NONE, None, hits, detail)


def greeks(pos, st: ExitState, inp: ExitInputs, policy: ExitPolicy, corroborated: bool) -> Signal:
    """
    Cond. 6 on the held contract. Stale Greeks -> DISABLED (never fabricated).
    Material deterioration (delta decay / IV crush) + adverse trend or flow -> EXIT;
    theta burden alone only warns (negative theta is normal for a long option).
    """
    if not inp.greeks_fresh or (inp.delta is None and inp.theta is None and inp.iv is None):
        return Signal(GREEKS, DISABLED, None, ("GREEKS_STALE",))
    prem = _price(inp, policy) or _f(getattr(pos, "last_premium", None))
    days = holding_days(policy, inp.hold_minutes_left)
    burden = theta_burden_pct(inp.theta, days, prem)
    gain = None
    if inp.em_pct is not None and inp.spot and inp.delta is not None and prem:
        gain = round(abs(inp.delta) * inp.spot * inp.em_pct / 100.0 / prem * 100.0, 4)
    ev: List[str] = []
    if burden is not None and (burden >= policy.theta_burden_max_pct or
                               (gain is not None and gain < burden + policy.cost_pct)):
        ev.append("THETA_BURDEN")
    delta_decay = (inp.delta is not None and st.entry_delta and
                   abs(inp.delta) <= st.entry_delta * (1.0 - policy.delta_drop_pct / 100.0))
    if delta_decay:
        ev.append("DELTA_DECAY")
    iv_crush = (inp.iv is not None and st.entry_iv and inp.iv <= st.entry_iv * (1.0 - policy.iv_drop_pct / 100.0))
    if iv_crush:
        ev.append("IV_CRUSH")
    detail = {"theta_burden_pct": burden, "holding_days": None if days is None else round(days, 6),
              "expected_gain_pct": gain, "delta": inp.delta, "entry_delta": st.entry_delta,
              "iv": inp.iv, "entry_iv": st.entry_iv, "corroborated": corroborated}
    if (delta_decay or iv_crush) and corroborated:
        return Signal(GREEKS, EXIT, None, tuple(ev), detail)
    if ev:
        return Signal(GREEKS, WARNING, None, tuple(ev), detail)
    return Signal(GREEKS, NONE, None, (), detail)


# ── Aggregator ─────────────────────────────────────────────────────────

HARD = (FIXED_STOP, TRAILING_STOP)
SOFT = (FLOW_OI, GREEKS, EXHAUSTION)


def priority_order(policy: ExitPolicy) -> Tuple[str, ...]:
    return (FIXED_STOP, TRAILING_STOP, fib_reason(policy.fib_level), SPREAD, FLOW_OI, GREEKS, EXHAUSTION)


def aggregate(signals: Dict[str, Signal], policy: ExitPolicy) -> Tuple[bool, str, Tuple[str, ...], Tuple[str, ...], str, str]:
    """
    (should_exit, primary, triggered, warnings, urgency, execution_policy).
    Hard stops never wait for anything; Fib / spread stand alone; the soft group
    needs >= 1 EXIT and EXIT + WARNING >= confirm_signals.
    """
    order = priority_order(policy)
    status = {k: signals[k].status for k in order if k in signals}
    soft_exit = [k for k in SOFT if status.get(k) == EXIT]
    soft_adverse = [k for k in SOFT if status.get(k) in (EXIT, WARNING)]
    soft_ok = bool(soft_exit) and len(soft_adverse) >= max(policy.confirm_signals, 1)
    qualifying = [k for k in order if status.get(k) == EXIT and (k not in SOFT or soft_ok)]
    warnings = tuple(k for k in order if status.get(k) == WARNING or (status.get(k) == EXIT and k not in qualifying))
    if not qualifying:
        return False, "", (), warnings, "", "NORMAL"
    primary = qualifying[0]
    triggered = tuple(k for k in order if status.get(k) == EXIT)          # every reason that fired
    emergency = SPREAD in triggered and signals[SPREAD].detail.get("execution_policy") == "EMERGENCY"
    if primary in HARD or primary == fib_reason(policy.fib_level) or emergency:
        urgency = "HIGH"
    else:
        urgency = "MEDIUM"
    return True, primary, triggered, warnings, urgency, "EMERGENCY" if emergency else "NORMAL"


def evaluate(pos, st: Optional[ExitState], inp: ExitInputs, policy: ExitPolicy) -> Tuple[ExitState, ExitDecision]:
    """One evaluation of an open position -> (new state, decision). Pure."""
    st = st or new_state(pos, inp)
    sgn = _sgn(pos.side)
    px = _price(inp, policy)

    # high-water mark: never lowered; shared with Module 18 where it is known
    high = max(st.high, float(getattr(pos, "max_premium", None) or 0.0), px or 0.0, inp.tsl_highest or 0.0)
    st = replace(st, high=round(high, 4))

    # first-seen baselines (entry context wins when ICARE recorded it)
    sp_now = spread_pct(inp.bid, inp.ask)
    if st.entry_spread_pct is None and sp_now is not None:
        st = replace(st, entry_spread_pct=sp_now)
    if inp.greeks_fresh and inp.delta is not None:
        st = replace(st, entry_delta=st.entry_delta if st.entry_delta is not None else abs(inp.delta),
                     peak_delta=max(st.peak_delta or 0.0, abs(inp.delta)))
    if inp.greeks_fresh and inp.iv is not None and st.entry_iv is None:
        st = replace(st, entry_iv=inp.iv)
    if inp.direction_score is not None and st.entry_direction is None:
        st = replace(st, entry_direction=inp.direction_score)
    intensity = intensity_score(inp.volume_signal, pos.side, inp.volume_surge, inp.em_confidence)
    if inp.spot is not None:
        if st.und_best is None or (inp.spot - st.und_best) * sgn > 0:
            st = replace(st, und_best=inp.spot, und_best_ms=inp.now_ms)
    gaps = _ema_gaps(st, inp)

    sigs: Dict[str, Signal] = {}
    sigs[FIXED_STOP] = fixed_stop(pos, inp, policy)
    sigs[TRAILING_STOP] = trailing_stop(pos, st, inp, policy)
    fib_sig, fib_n = fibonacci(pos, st, inp, policy)
    sigs[fib_sig.reason] = fib_sig
    sp_sig, sp_since, sp_n = spread(pos, st, inp, policy)
    sigs[SPREAD] = sp_sig
    fl_sig, streak = flow_oi(pos, st, inp, policy)
    sigs[FLOW_OI] = fl_sig
    ex_sig = exhaustion(pos, st, inp, policy, gaps, intensity)
    sigs[EXHAUSTION] = ex_sig
    corroborated = fl_sig.status in (EXIT, WARNING) or ex_sig.status in (EXIT, WARNING)
    sigs[GREEKS] = greeks(pos, st, inp, policy, corroborated)

    # missing market data: alert (never silently drop protection); optional exit
    alerts: List[str] = []
    stale_since = None
    if px is None:
        stale_since = st.quote_stale_since_ms if st.quote_stale_since_ms is not None else inp.now_ms
        alerts.append(DATA_STALE)
    if not inp.greeks_fresh:
        alerts.append("GREEKS_STALE")
    if inp.tsl_stop is None:
        alerts.append("TSL_ENGINE_STALE")

    should, primary, triggered, warns, urgency, policy_x = aggregate(sigs, policy)
    if (not should and stale_since is not None and policy.stale_exit_sec > 0
            and inp.now_ms - stale_since >= policy.stale_exit_sec * 1000.0):
        should, primary, triggered, urgency, policy_x = True, DATA_STALE, (DATA_STALE,), "HIGH", "EMERGENCY"

    peak_i = st.peak_intensity
    if intensity is not None:
        peak_i = max(peak_i if peak_i is not None else intensity, intensity)
    st = replace(st, fib_breach_n=fib_n, spread_since_ms=sp_since, spread_n=sp_n, flow_streak=streak,
                 ema_gaps=gaps, peak_intensity=peak_i, last_spot=inp.spot if inp.spot is not None else st.last_spot,
                 quote_stale_since_ms=stale_since)
    tsl_px = sigs[TRAILING_STOP].price
    sl_px = sigs[FIXED_STOP].price
    eff = max([p for p in (sl_px, tsl_px) if p is not None], default=None)
    dec = ExitDecision(
        should_exit=should, primary_reason=primary, triggered_reasons=triggered, warnings=warns,
        urgency=urgency, execution_policy=policy_x, current_price=px, high=st.high,
        fixed_stop=sl_px, trailing_stop=tsl_px, effective_stop=eff,
        fib_level=policy.fib_level, fib_price=fib_sig.price, alerts=tuple(alerts), signals=sigs,
    )
    return st, dec


# ── Output command / snapshots ─────────────────────────────────────────

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


def should_emit(st: ExitState, dec: ExitDecision) -> bool:
    """One EXIT_POSITION per position: never a second command for the same trade."""
    return dec.should_exit and not st.command_ms


def mark_emitted(st: ExitState, now_ms: int) -> ExitState:
    return replace(st, command_ms=now_ms, exit_id=st.exit_id or f"EX-{st.trade_id}")


def market_snapshot(inp: ExitInputs, dec: ExitDecision) -> dict:
    """Market + Greeks context at the decision (kept on the journal record)."""
    g = dec.signals.get(GREEKS)
    return {
        "bid": inp.bid, "ask": inp.ask, "ltp": inp.ltp, "bid_qty": inp.bid_qty,
        "spread_pct": spread_pct(inp.bid, inp.ask), "spot": inp.spot, "optexit_status": inp.optexit_status,
        "contract_imbalance": inp.contract_imbalance, "contract_flow_bias": inp.contract_flow_bias,
        "underlying_flow_bias": inp.und_flow_bias, "volume_signal": inp.volume_signal,
        "strike_oi_buildup": inp.strike_oi_buildup, "underlying_buildup": inp.und_buildup,
        "underlying_buildup_source": inp.und_buildup_source or None,
        "st_bias": inp.st_bias, "ema9": inp.ema9, "ema26": inp.ema26, "direction_score": inp.direction_score,
        "composite_score": inp.composite_score,
        "greeks_fresh": inp.greeks_fresh, "delta": inp.delta, "gamma": inp.gamma, "theta": inp.theta,
        "vega": inp.vega, "iv": inp.iv,
        "theta_burden_pct": g.detail.get("theta_burden_pct") if g else None,
        "high": dec.high, "fib_price": dec.fib_price, "trailing_stop": dec.trailing_stop,
        "fixed_stop": dec.fixed_stop,
    }


def build_command(pos, st: ExitState, dec: ExitDecision, now_ms: int) -> dict:
    """Spec §6 EXIT_POSITION. Quantity = the position's ACTUAL open qty (the executor never sells more)."""
    ts = dt.datetime.fromtimestamp(now_ms / 1000.0, IST).isoformat(timespec="seconds")
    return {
        "command": "EXIT_POSITION",
        "exit_id": st.exit_id or f"EX-{pos.trade_id}",
        "trade_id": pos.trade_id,
        "option_symbol": pos.tradingsymbol,
        "symbol": pos.symbol,
        "option_type": normalize_side(pos.side),
        "position_side": "LONG",
        "quantity": pos.qty,
        "lot_size": pos.lot_size,
        "primary_reason": dec.primary_reason,
        "triggered_reasons": list(dec.triggered_reasons),
        "warnings": list(dec.warnings),
        "entry_price": pos.entry_premium,
        "current_price": dec.current_price,
        "high_price": dec.high,
        "fixed_stop_price": dec.fixed_stop,
        "trailing_stop_price": dec.trailing_stop,
        "effective_stop_price": dec.effective_stop,
        fib_key(dec.fib_level): dec.fib_price,
        "fibonacci_level": dec.fib_level,
        "urgency": dec.urgency,
        "execution_policy": dec.execution_policy,
        "timestamp": ts,
        "ts_ms": now_ms,
    }


def decision_doc(pos, st: ExitState, dec: ExitDecision, inp: ExitInputs, policy: ExitPolicy, now_ms: int) -> dict:
    """md:exit:decision:{trade_id} — what the journal reads."""
    d = dec.to_dict()
    d.update(trade_id=pos.trade_id, tradingsymbol=pos.tradingsymbol, symbol=pos.symbol, mode=policy.mode,
             updated_ms=now_ms, command_ms=st.command_ms, exit_id=st.exit_id,
             snapshot=market_snapshot(inp, dec))
    return d


# ── Journal hooks (run_trade_journal.py) ───────────────────────────────

def journal_reason(primary: str) -> str:
    """FIXED_STOP_HIT -> SL, TRAILING_STOP_HIT -> TRAILING_STOP (legacy codes); others unchanged."""
    return JOURNAL_REASON.get(primary, primary)


def journal_exit_decision(doc: dict, trade_id: str, now_ms: int, mode: str, max_age_ms: int) -> Optional[str]:
    """Forced journal exit reason, only in EXIT_ENGINE_MODE=active while the engine is live."""
    if mode != "active" or not doc or str(doc.get("trade_id") or "") != trade_id:
        return None
    if now_ms - int(_f(doc.get("updated_ms"), 0) or 0) > max_age_ms:
        return None
    if not doc.get("should_exit") or not doc.get("primary_reason"):
        return None
    return journal_reason(str(doc["primary_reason"]))


def exit_request_fields(doc: dict, trade_id: str) -> Dict[str, str]:
    """Additive md:exec:exit_request fields (the executor ignores unknown keys)."""
    if not doc or str(doc.get("trade_id") or "") != trade_id or not doc.get("should_exit"):
        return {}
    return {
        "primary_reason": str(doc.get("primary_reason") or ""),
        "triggered_reasons": json.dumps(doc.get("triggered_reasons") or [], separators=(",", ":")),
        "urgency": str(doc.get("urgency") or ""),
        "execution_policy": str(doc.get("execution_policy") or ""),
        "exit_id": str(doc.get("exit_id") or ""),
    }


def journal_fields(doc: dict, pos, journal_reason_code: str = "") -> Dict[str, object]:
    """
    Exit record extras: primary / secondary triggers, warnings and the market +
    Greeks snapshot at exit. Secondary = every other trigger, incl. the engine's
    own primary when the journal closed for a different reason (e.g. TIME).
    """
    if not doc or str(doc.get("trade_id") or "") != pos.trade_id:
        return {"exit_engine_status": ""}
    triggered = [str(x) for x in (doc.get("triggered_reasons") or [])]
    primary = str(doc.get("primary_reason") or "")
    own = journal_reason_code and primary and journal_reason(primary) == journal_reason_code
    secondary = [x for x in triggered if not (own and x == primary)]
    snap = doc.get("snapshot") or {}
    return {
        "exit_engine_status": "EXIT" if doc.get("should_exit") else "MONITORING",
        "exit_engine_mode": str(doc.get("mode") or ""),
        "exit_primary_reason": primary,
        "exit_triggered_reasons": json.dumps(triggered, separators=(",", ":")),
        "exit_secondary_reasons": json.dumps(secondary, separators=(",", ":")),
        "exit_warnings": json.dumps(list(doc.get("warnings") or []), separators=(",", ":")),
        "exit_urgency": str(doc.get("urgency") or ""),
        "exit_execution_policy": str(doc.get("execution_policy") or ""),
        "exit_fib_price": _f(doc.get("fib_price")),
        "exit_tsl_price": _f(doc.get("trailing_stop")),
        "exit_effective_stop": _f(doc.get("effective_stop")),
        "exit_decided_ms": doc.get("command_ms") or doc.get("updated_ms"),
        "exit_snapshot": json.dumps(snap, separators=(",", ":"), default=str),
    }
