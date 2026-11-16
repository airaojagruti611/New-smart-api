"""
Counterfactual exit replay (spec Module 20 §3, §5, §8 step 5).

The SAME recorded premium path is replayed under each candidate exit policy, so
policies are compared on identical evidence. Long options only (the algo buys CE/PE).

Policy rules (the exact rule is part of the policy and stored with every result):
  Layer 1  fixed SL: stop = entry x (1 - sl_pct/100), always active — the replay can
           never remove it (spec §5 Layer 1).
  Layer 2  trailing stop: once the highest bid reaches entry x (1 + activate_pct/100)
           (activate_pct = 0 -> trails from the first tick), stop = max(stop,
           highest x (1 - trail_pct/100)). The stop only ratchets up.
           Spec example (entry 100, SL 10 %, immediate trail):
             high 110 -> 8 % 101.20 / 12 % 96.80;  high 140 -> 128.80 / 123.20;
             high 200 -> 184.00 / 176.00
  target   optional fixed profit target (full exit)
  time     the trade's own time stop / EOD cut-off when honor_time_stop

Order of evaluation per observation: update the high with the bid, recompute the stop,
exit if bid <= stop — the stop never uses a price seen later (no look-ahead).

Fill model (spec §11 "slippage, charges, realistic fills, stop-trigger rules"): a
triggered exit sells at the OBSERVED bid of the triggering observation (a gap through
the stop fills below it) less exit_slippage_pct; charges come from `cost_fn` (the worker
passes charges.json rates) per order — a split exit pays per leg. A path that ends
before any exit closes at its last bid with censored = True (reported, not hidden).

Profit-lock + runner (spec §5, "future enhancement"; OFF by default and replay-only —
never wired into live exits): once the high reaches lock_trigger_pct, the lock leg
(floor(lots x lock_fraction) lots) trails at lock_trail_pct while the runner trails at
runner_trail_pct as long as the snapshot says the trend is strong, otherwise at
lock_trail_pct. A 1-lot position cannot split (lot-size constraint): the whole position
becomes the runner and the result is flagged PARTIAL_UNAVAILABLE.
"""

from __future__ import annotations

import math
import statistics
from dataclasses import asdict, dataclass, field
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple

from .path import PathPoint, usable

CostFn = Callable[[str, float, int], float]      # (side, turnover, orders) -> rupees


@dataclass(frozen=True)
class ExitPolicy:
    name: str
    sl_pct: float = 10.0
    trail_pct: Optional[float] = None
    activate_pct: float = 0.0
    target_pct: Optional[float] = None
    honor_time_stop: bool = True
    # profit-lock + runner (None = off)
    lock_trigger_pct: Optional[float] = None
    lock_trail_pct: Optional[float] = None
    runner_trail_pct: Optional[float] = None
    lock_fraction: float = 0.0

    @property
    def is_profit_lock(self) -> bool:
        return self.lock_trigger_pct is not None

    def describe(self) -> str:
        parts = [f"fixed SL {self.sl_pct:g}% below entry (always on)"]
        if self.trail_pct is not None:
            act = "immediately" if not self.activate_pct else f"after +{self.activate_pct:g}%"
            parts.append(f"trail {self.trail_pct:g}% below the highest bid, active {act}")
        if self.target_pct is not None:
            parts.append(f"target +{self.target_pct:g}%")
        if self.is_profit_lock:
            parts.append(f"profit-lock at +{self.lock_trigger_pct:g}%: lock {self.lock_fraction:g} of lots at "
                         f"{self.lock_trail_pct:g}% trail, runner {self.runner_trail_pct:g}% while trend strong "
                         f"else {self.lock_trail_pct:g}%")
        parts.append("time stop honoured" if self.honor_time_stop else "no time stop")
        return "; ".join(parts)

    def to_dict(self) -> dict:
        return asdict(self)


def trail_stop(high: float, entry: float, sl_pct: float, trail_pct: Optional[float],
               activate_pct: float = 0.0, prev_stop: Optional[float] = None) -> float:
    """Stop level for a long option: max(fixed SL, trail off the high once active), ratcheted."""
    stop = entry * (1.0 - sl_pct / 100.0)
    if trail_pct is not None and high >= entry * (1.0 + activate_pct / 100.0) - 1e-9:
        stop = max(stop, high * (1.0 - trail_pct / 100.0))
    if prev_stop is not None:
        stop = max(stop, prev_stop)
    return round(stop, 4)


def parse_policies(raw: str) -> List[ExitPolicy]:
    """'NAME:sl:trail:activate[:target]' separated by ';' (trail '' or '-' = none)."""
    out = []
    for item in (raw or "").split(";"):
        bits = [b.strip() for b in item.split(":")]
        if len(bits) < 2 or not bits[0]:
            continue
        num = lambda i: None if len(bits) <= i or bits[i] in ("", "-") else float(bits[i])   # noqa: E731
        out.append(ExitPolicy(name=bits[0], sl_pct=num(1) or 0.0, trail_pct=num(2),
                              activate_pct=num(3) or 0.0, target_pct=num(4)))
    return out


def profit_lock_policy(name: str, sl_pct: float, base_trail_pct: Optional[float], trigger_pct: float,
                       lock_trail_pct: float, runner_trail_pct: float, lock_fraction: float) -> ExitPolicy:
    return ExitPolicy(name=name, sl_pct=sl_pct, trail_pct=base_trail_pct, lock_trigger_pct=trigger_pct,
                      lock_trail_pct=lock_trail_pct, runner_trail_pct=runner_trail_pct,
                      lock_fraction=max(0.0, min(1.0, lock_fraction)))


# ── Replay ─────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class TradePath:
    """Everything the replay needs about one trade, as known at entry + the observed path."""
    trade_id: str
    entry_px: float
    entry_ts_ms: int
    qty: float
    lot_size: float
    points: Tuple[PathPoint, ...]
    time_stop_ms: Optional[int] = None
    regime: str = ""
    context: Dict[str, str] = field(default_factory=dict)

    @property
    def lots(self) -> int:
        return max(int(round(self.qty / self.lot_size)), 1) if self.lot_size else 1


@dataclass(frozen=True)
class Leg:
    qty: float
    exit_px: float
    exit_ts_ms: int
    reason: str


@dataclass(frozen=True)
class ReplayResult:
    trade_id: str
    policy: str
    entry_px: float
    qty: float
    exit_px: float
    exit_ts_ms: int
    exit_reason: str
    legs: Tuple[Leg, ...]
    gross_pnl: float
    costs: float
    net_pnl: float
    gross_pct: float
    net_pct: float
    mfe_held_pct: float            # best return while this policy held the trade
    path_max_pct: float            # best return anywhere on the observed path (incl. post-exit)
    capture_ratio: Optional[float]  # gross exit return / mfe_held (None when mfe_held <= 0)
    censored: bool
    flags: Tuple[str, ...] = ()
    regime: str = ""
    entry_ts_ms: int = 0

    def to_dict(self) -> dict:
        d = asdict(self)
        d["legs"] = [asdict(x) for x in self.legs]
        d["flags"] = list(self.flags)
        return d


def _split(tp: TradePath, policy: ExitPolicy) -> Tuple[List[float], List[str]]:
    """Leg quantities [lock, runner] for the profit-lock policy; [qty] otherwise."""
    if not policy.is_profit_lock or policy.lock_fraction <= 0:
        return [tp.qty], []
    lots = tp.lots
    lock_lots = int(math.floor(lots * policy.lock_fraction + 1e-9))
    if lock_lots <= 0:
        return [tp.qty], ["PARTIAL_UNAVAILABLE"]
    if lock_lots >= lots:
        return [tp.qty], ["LOCK_WHOLE_POSITION"]
    q_lock = lock_lots * tp.lot_size
    return [q_lock, tp.qty - q_lock], []


def replay(tp: TradePath, policy: ExitPolicy, slippage_pct: float = 0.0,
           cost_fn: Optional[CostFn] = None) -> ReplayResult:
    pts = [p for p in usable(tp.points) if p.ts_ms >= tp.entry_ts_ms]
    entry = tp.entry_px
    qtys, flags = _split(tp, policy)
    lock_whole = "LOCK_WHOLE_POSITION" in flags
    # leg roles: 'lock' trails tight after the trigger, 'runner' wide while strong
    roles = (["lock", "runner"] if len(qtys) == 2 else (["lock"] if lock_whole else ["runner"]))
    stops = [None] * len(qtys)
    open_legs = list(range(len(qtys)))
    legs: List[Optional[Leg]] = [None] * len(qtys)
    high = entry
    triggered = False
    target = entry * (1.0 + policy.target_pct / 100.0) if policy.target_pct is not None else None
    slip = max(slippage_pct, 0.0) / 100.0

    def fill(bid: float) -> float:
        return round(bid * (1.0 - slip), 4)

    for p in pts:
        high = max(high, p.bid)
        if policy.is_profit_lock and not triggered and high >= entry * (1.0 + policy.lock_trigger_pct / 100.0) - 1e-9:
            triggered = True
        for i in list(open_legs):
            pct, act = policy.trail_pct, policy.activate_pct
            if triggered:
                if roles[i] == "lock" or not p.strong:
                    pct = policy.lock_trail_pct
                else:
                    pct = policy.runner_trail_pct
                act = 0.0
            stops[i] = trail_stop(high, entry, policy.sl_pct, pct, act, stops[i])
            reason = None
            if p.bid <= stops[i]:
                reason = "FIXED_SL" if stops[i] <= entry * (1.0 - policy.sl_pct / 100.0) + 1e-9 else "TRAILING_STOP"
            elif target is not None and p.bid >= target:
                reason = "TARGET"
            elif policy.honor_time_stop and tp.time_stop_ms and p.ts_ms >= tp.time_stop_ms:
                reason = "TIME"
            if reason:
                legs[i] = Leg(qtys[i], fill(p.bid), p.ts_ms, reason)
                open_legs.remove(i)
        if not open_legs:
            break

    censored = False
    if open_legs:
        last = pts[-1] if pts else PathPoint(tp.entry_ts_ms, entry)
        censored = True
        for i in open_legs:
            legs[i] = Leg(qtys[i], round(last.bid, 4), last.ts_ms, "PATH_END")
    done = [x for x in legs if x is not None]
    exit_ts = max(x.exit_ts_ms for x in done)
    qty = sum(x.qty for x in done)
    exit_px = sum(x.exit_px * x.qty for x in done) / qty if qty else entry
    gross = sum((x.exit_px - entry) * x.qty for x in done)
    costs = 0.0
    if cost_fn is not None:
        costs = cost_fn("BUY", entry * tp.qty, 1) + sum(cost_fn("SELL", x.exit_px * x.qty, 1) for x in done)
    net = gross - costs
    notional = entry * tp.qty
    held = [p.bid for p in pts if p.ts_ms <= exit_ts]
    mfe_held = (max(held + [entry]) / entry - 1.0) * 100.0
    path_max = (max([p.bid for p in pts] + [entry]) / entry - 1.0) * 100.0
    gross_pct = (exit_px / entry - 1.0) * 100.0
    reasons = "+".join(dict.fromkeys(x.reason for x in done))
    return ReplayResult(
        trade_id=tp.trade_id, policy=policy.name, entry_px=entry, qty=tp.qty, exit_px=round(exit_px, 4),
        exit_ts_ms=exit_ts, exit_reason=reasons, legs=tuple(done), gross_pnl=round(gross, 2), costs=round(costs, 2),
        net_pnl=round(net, 2), gross_pct=round(gross_pct, 4),
        net_pct=round(net / notional * 100.0, 4) if notional else 0.0,
        mfe_held_pct=round(mfe_held, 4), path_max_pct=round(path_max, 4),
        capture_ratio=round(gross_pct / mfe_held, 4) if mfe_held > 1e-9 else None,
        censored=censored, flags=tuple(flags), regime=tp.regime, entry_ts_ms=tp.entry_ts_ms,
    )


# ── Policy evaluation ──────────────────────────────────────────────────

def _max_drawdown(values: Sequence[float]) -> float:
    """Largest peak-to-trough fall of the cumulative sum (<= 0)."""
    peak = cum = 0.0
    worst = 0.0
    for v in values:
        cum += v
        peak = max(peak, cum)
        worst = min(worst, cum - peak)
    return round(worst, 4)


def _worst_streak(values: Sequence[float]) -> int:
    best = cur = 0
    for v in values:
        cur = cur + 1 if v <= 0 else 0
        best = max(best, cur)
    return best


def evaluate(results: Iterable[ReplayResult], big_winner_pct: float = 100.0,
             open_profit_pct: float = 20.0) -> dict:
    """
    Spec §3 comparison metrics for one policy (results in any order; sorted by entry time):
    net P&L, % profitable, avg winner / loser, median, expectancy, max drawdown, worst
    losing streak, MFE captured, large winners cut short, profit -> loss flips,
    risk-adjusted return and a per-regime breakdown.
    """
    rs = sorted(results, key=lambda x: (x.entry_ts_ms, x.trade_id))
    n = len(rs)
    if not n:
        return {"n": 0}
    pct = [x.net_pct for x in rs]
    rs_pnl = [x.net_pnl for x in rs]
    wins = [x for x in pct if x > 0]
    losses = [x for x in pct if x <= 0]
    sd = statistics.pstdev(pct) if n > 1 else 0.0
    down = [min(x, 0.0) for x in pct]
    dsd = math.sqrt(sum(d * d for d in down) / n)
    caps = [x.capture_ratio for x in rs if x.capture_ratio is not None]
    big = [x for x in rs if x.path_max_pct >= big_winner_pct]
    regimes: Dict[str, List[float]] = {}
    for x in rs:
        regimes.setdefault(x.regime or "UNKNOWN", []).append(x.net_pct)
    return {
        "n": n,
        "total_net_pnl": round(sum(rs_pnl), 2),
        "win_rate": round(len(wins) / n, 4),
        "avg_winner_pct": round(statistics.fmean(wins), 4) if wins else None,
        "avg_loser_pct": round(statistics.fmean(losses), 4) if losses else None,
        "median_pct": round(statistics.median(pct), 4),
        "expectancy_pct": round(statistics.fmean(pct), 4),
        "expectancy_rs": round(statistics.fmean(rs_pnl), 2),
        "std_pct": round(sd, 4),
        "max_drawdown_rs": round(_max_drawdown(rs_pnl), 2),
        "max_drawdown_pct": _max_drawdown(pct),
        "worst_losing_streak": _worst_streak(pct),
        "avg_mfe_capture": round(statistics.fmean(caps), 4) if caps else None,
        "big_winners_on_path": len(big),
        "big_winners_cut_short": sum(1 for x in big if x.gross_pct < big_winner_pct),
        "profit_to_loss": sum(1 for x in rs if x.mfe_held_pct >= open_profit_pct and x.net_pnl <= 0),
        "risk_adjusted": round(statistics.fmean(pct) / sd, 4) if sd > 0 else None,
        "sortino": round(statistics.fmean(pct) / dsd, 4) if dsd > 0 else None,
        "censored": sum(1 for x in rs if x.censored),
        "by_regime": {k: {"n": len(v), "expectancy_pct": round(statistics.fmean(v), 4),
                          "win_rate": round(sum(1 for z in v if z > 0) / len(v), 4)} for k, v in regimes.items()},
    }


def compare_policies(paths: Sequence[TradePath], policies: Sequence[ExitPolicy], slippage_pct: float = 0.0,
                     cost_fn: Optional[CostFn] = None, big_winner_pct: float = 100.0,
                     open_profit_pct: float = 20.0) -> Tuple[Dict[str, dict], Dict[str, List[ReplayResult]]]:
    """Replay every path under every policy -> ({policy: metrics}, {policy: results})."""
    results = {p.name: [replay(tp, p, slippage_pct, cost_fn) for tp in paths] for p in policies}
    metrics = {k: evaluate(v, big_winner_pct, open_profit_pct) for k, v in results.items()}
    return metrics, results
