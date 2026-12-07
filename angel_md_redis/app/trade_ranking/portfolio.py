"""
Trade Ranking Engine — hard gates, ranking and correlation filter
(DECISION.md §6 R13, R14, brief §18–§21).

Gates can never be overridden by the score. Ranking sorts eligible
candidates (score, then EV per risk, then probability), keeps one side per
underlying, at most `max_per_sector` new trades per sector (open positions
count), and no more than the free slots. Nothing is ever forced: an empty
survivor list is NO_TRADE.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from typing import Dict, List, Optional, Tuple

from app.icare import daily_loss_room
from app.trade_ranking.candidate import Candidate, Context, RankResult
from app.trade_ranking.config import RankConfig

GATE_REASONS = {
    "kill_switch": "KILL_SWITCH_ACTIVE",
    "probability": "PROBABILITY_BELOW_PROFILE",
    "liquidity": "LIQUIDITY_BELOW_MIN",
    "spread": "SPREAD_ABOVE_MAX",
    "lot_fit": "LOT_NOT_FEASIBLE",
    "duplicate": "DUPLICATE_POSITION",
    "reentry_block": "REENTRY_BLOCKED",
    "daily_loss": "DAILY_LOSS_LIMIT",
    "exposure": "PORTFOLIO_EXPOSURE_LIMIT",
    "circuit": "CIRCUIT_LIMIT",
    "direction": "DIRECTION_CONFLICT",
    "ev": "NEGATIVE_EV",
    "ev_min": "LOW_EV",
    "trend_vol": "WEAK_TREND_HIGH_VOL",
}


def hard_gates(
    c: Candidate, ctx: Context, cfg: RankConfig, *, feasible_lots: int, direction_conflict: bool,
    ev_per_lot: Optional[float], ev_per_risk: Optional[float],
) -> Tuple[Dict[str, bool], List[str]]:
    """(gate -> passed, flags). Unknown inputs pass the gate only where the brief allows (flagged)."""
    flags: List[str] = []
    capital = max(ctx.total_capital, 0.0)
    g: Dict[str, bool] = {}
    g["kill_switch"] = not ctx.kill_switch
    g["probability"] = c.probability is not None and c.probability >= cfg.profile.min_probability
    g["liquidity"] = (
        c.liquidity_score is not None and c.liquidity_score >= cfg.min_liquidity
        and (c.liquidity_band or "").strip().upper() != "RED"
    )
    g["spread"] = c.spread_pct is not None and c.spread_pct <= cfg.max_spread_pct
    g["lot_fit"] = feasible_lots > 0
    g["duplicate"] = c.symbol.upper() not in ctx.open_symbols
    g["reentry_block"] = f"{c.symbol.upper()}:{c.side.upper()}" not in ctx.blocked
    # Same boundary as ICARE: no room left (day_pnl <= -limit) or unknown day PnL -> blocked.
    g["daily_loss"] = ctx.day_pnl_known and not (
        capital > 0 and daily_loss_room(capital, ctx.day_pnl, ctx.daily_loss_limit_pct) <= 0
    )
    g["exposure"] = (
        ctx.open_positions < ctx.max_open_trades
        and ctx.open_risk < capital * ctx.max_portfolio_risk_pct / 100.0
    )
    g["circuit"], circ_flag = circuit_gate(c, cfg)
    if circ_flag:
        flags.append(circ_flag)
    g["direction"] = not direction_conflict
    g["ev"] = ev_per_lot is not None and ev_per_lot > 0
    g["ev_min"] = ev_per_risk is not None and ev_per_risk >= cfg.profile.min_ev_r
    g["trend_vol"], tv_flag = trend_vol_gate(c, cfg)
    if tv_flag:
        flags.append(tv_flag)
    return g, flags


def circuit_gate(c: Candidate, cfg: RankConfig) -> Tuple[bool, str]:
    """(passed, flag). Blocks when the contract trades within circuit_band_pct of either
    limit (near upper: no sellers to buy from; near lower: no buyers to exit to). Each
    limit is checked on its own when present (> 0); no LTP or no limit -> passes,
    flagged CIRCUIT_UNCHECKED (feed omitted the band)."""
    up = c.upper_circuit if c.upper_circuit and c.upper_circuit > 0 else None
    lo = c.lower_circuit if c.lower_circuit and c.lower_circuit > 0 else None
    if c.ltp is None or c.ltp <= 0 or (up is None and lo is None):
        return True, "CIRCUIT_UNCHECKED"
    band = cfg.circuit_band_pct / 100.0
    if up is not None and c.ltp >= up * (1 - band):
        return False, ""
    if lo is not None and c.ltp <= lo * (1 + band):
        return False, ""
    return True, ""


def trend_vol_gate(c: Candidate, cfg: RankConfig) -> Tuple[bool, str]:
    """(passed, flag). Weak trend AND high volatility -> NO TRADE (never a wider SL).
    Either input unknown -> passes, flagged TREND_VOL_UNCHECKED."""
    if not cfg.veto_weak_trend_high_vol:
        return True, ""
    trend = (c.trend_strength or "").strip().upper()
    vol = (c.volatility_band or "").strip().upper()
    if trend in ("", "UNKNOWN") or vol in ("", "UNKNOWN"):
        return True, "TREND_VOL_UNCHECKED"
    return not (trend in cfg.veto_trend_labels and vol in cfg.veto_vol_bands), ""


def failed_reasons(gates: Dict[str, bool]) -> List[str]:
    out = [GATE_REASONS[k] for k, ok in gates.items() if not ok]
    if "NEGATIVE_EV" in out and "LOW_EV" in out:
        out.remove("LOW_EV")
    return out


def _sort_key(r: RankResult):
    return (
        -(r.trade_score if r.trade_score is not None else -1.0),
        -(r.ev_per_risk if r.ev_per_risk is not None else -1e9),
        -(r.probability if r.probability is not None else -1.0),
        r.symbol,
        r.side,
    )


@dataclass(frozen=True)
class CycleSummary:
    scanned: int
    data_insufficient: int
    rejected: int
    watch: int
    eligible: int
    taken: int
    outcome: str                          # TRADE / NO_TRADE
    taken_ids: List[str]

    def to_dict(self) -> dict:
        return asdict(self)


def _demote(r: RankResult, reason: str) -> RankResult:
    return replace(r, decision="WATCH", reject_reasons=r.reject_reasons + [reason])


def rank(results: List[RankResult], ctx: Context, cfg: RankConfig) -> Tuple[List[RankResult], CycleSummary]:
    scored = sorted([r for r in results if r.trade_score is not None], key=_sort_key)
    unscored = [r for r in results if r.trade_score is None]
    eligible = sum(1 for r in scored if r.decision == "TAKE_TRADE")

    slots = max(ctx.max_open_trades - ctx.open_positions, 0)
    sector_count = dict(ctx.open_sectors)
    taken_syms: set = set()
    out: List[RankResult] = []
    taken: List[str] = []
    for i, r in enumerate(scored, start=1):
        r = replace(r, rank=i)
        if r.decision == "TAKE_TRADE":
            sec = r.sector
            if r.symbol in taken_syms:
                r = _demote(r, "CORRELATED_SAME_UNDERLYING")
            elif sec and sector_count.get(sec, 0) >= cfg.max_per_sector:
                r = _demote(r, "CORRELATED_SECTOR")
            elif len(taken) >= slots:
                r = _demote(r, "NO_SLOT")
            else:
                taken.append(r.candidate_id)
                taken_syms.add(r.symbol)
                if sec:
                    sector_count[sec] = sector_count.get(sec, 0) + 1
        out.append(r)
    out.extend(unscored)

    summary = CycleSummary(
        scanned=len(results),
        data_insufficient=sum(1 for r in out if r.decision == "DATA_INSUFFICIENT"),
        rejected=sum(1 for r in out if r.decision == "REJECT"),
        watch=sum(1 for r in out if r.decision == "WATCH"),
        eligible=eligible,
        taken=len(taken),
        outcome="TRADE" if taken else "NO_TRADE",
        taken_ids=taken,
    )
    return out, summary
