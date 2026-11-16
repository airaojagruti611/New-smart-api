"""
Parameter recommendation -> validation -> paper test -> approval (spec Module 20 §1, §8, §11).

validate_candidate() compares a candidate exit policy against the baseline on the SAME
trades:
  * chronological holdout: the last holdout_frac of trades (by entry time) are unseen
  * paired per-trade difference of net % (candidate - baseline) on the holdout:
    mean, standard error, t, 95 % interval  -> uncertainty
  * walk-forward: expanding window, wf_folds test chunks; in each fold the policy with
    the better TRAIN expectancy is "selected" and scored on the next chunk
  * drawdown impact: candidate holdout max drawdown may be at most max_dd_worsen_pct
    worse than the baseline's
Evidence is "sufficient" only with >= min_holdout unseen trades and |t| >= 2.
Action: "paper test" (VALIDATED) when the candidate is better out-of-sample by
>= min_benefit_pct per trade, significant, wins the walk-forward majority and keeps the
drawdown within the limit; "reject" when sufficient evidence says otherwise;
"keep collecting" (INSUFFICIENT_EVIDENCE) when the sample cannot tell.

A recommendation NEVER changes a live parameter. transition() records every status
change with actor / time / note; APPROVED only follows PAPER_TESTING, and approval is a
record that a human accepted the evidence — applying the setting stays a manual config
change, under Risk Management and the Circuit Breaker (applied is always 0 here).
"""

from __future__ import annotations

import math
import statistics
from typing import Dict, List, Optional, Sequence, Tuple

from .exit_replay import ReplayResult, evaluate

PROPOSED = "PROPOSED"
INSUFFICIENT = "INSUFFICIENT_EVIDENCE"
VALIDATED = "VALIDATED"
PAPER_TESTING = "PAPER_TESTING"
APPROVED = "APPROVED"
REJECTED = "REJECTED"
SUPERSEDED = "SUPERSEDED"

TRANSITIONS = {
    PROPOSED: {VALIDATED, INSUFFICIENT, REJECTED, SUPERSEDED},
    INSUFFICIENT: {VALIDATED, REJECTED, SUPERSEDED},
    VALIDATED: {PAPER_TESTING, REJECTED, SUPERSEDED},
    PAPER_TESTING: {APPROVED, REJECTED, SUPERSEDED},
    APPROVED: {SUPERSEDED},
    REJECTED: set(),
    SUPERSEDED: set(),
}
HUMAN_ONLY = {PAPER_TESTING, APPROVED}


def _paired(cand: Sequence[ReplayResult], base: Sequence[ReplayResult]) -> List[Tuple[ReplayResult, ReplayResult]]:
    b = {x.trade_id: x for x in base}
    pairs = [(c, b[c.trade_id]) for c in cand if c.trade_id in b]
    return sorted(pairs, key=lambda cb: (cb[0].entry_ts_ms, cb[0].trade_id))


def paired_stats(diffs: Sequence[float]) -> dict:
    n = len(diffs)
    if n == 0:
        return {"n": 0}
    mean = statistics.fmean(diffs)
    sd = statistics.stdev(diffs) if n > 1 else 0.0
    se = sd / math.sqrt(n) if n > 1 else None
    if se:
        t: Optional[float] = round(mean / se, 3)
    elif n > 1:                                   # identical differences on every trade
        t = 0.0 if mean == 0 else (999.0 if mean > 0 else -999.0)
    else:
        t = None
    return {"n": n, "mean_diff_pct": round(mean, 4), "sd": round(sd, 4),
            "se": None if se is None else round(se, 4),
            "t": t,
            "ci95_lo": None if se is None else round(mean - 1.96 * se, 4),
            "ci95_hi": None if se is None else round(mean + 1.96 * se, 4)}


def walk_forward(pairs: Sequence[Tuple[ReplayResult, ReplayResult]], folds: int) -> dict:
    """Expanding-window walk-forward over chronologically ordered (candidate, baseline) pairs."""
    n = len(pairs)
    if folds < 1 or n < folds + 1:
        return {"folds": 0}
    size = n // (folds + 1)
    rows, sel_test = [], []
    for k in range(1, folds + 1):
        train = pairs[: k * size]
        test = pairs[k * size: (k + 1) * size if k < folds else n]
        if not train or not test:
            continue
        c_tr = statistics.fmean(c.net_pct for c, _ in train)
        b_tr = statistics.fmean(b.net_pct for _, b in train)
        c_te = statistics.fmean(c.net_pct for c, _ in test)
        b_te = statistics.fmean(b.net_pct for _, b in test)
        pick = "candidate" if c_tr > b_tr else "baseline"
        sel_test.extend(c.net_pct if pick == "candidate" else b.net_pct for c, b in test)
        rows.append({"fold": k, "train_n": len(train), "test_n": len(test), "selected": pick,
                     "cand_test_pct": round(c_te, 4), "base_test_pct": round(b_te, 4),
                     "cand_wins": int(c_te > b_te)})
    return {"folds": len(rows), "rows": rows, "cand_fold_wins": sum(r["cand_wins"] for r in rows),
            "selection_oos_expectancy_pct": round(statistics.fmean(sel_test), 4) if sel_test else None}


def validate_candidate(candidate: str, baseline: str, cand_results: Sequence[ReplayResult],
                       base_results: Sequence[ReplayResult], holdout_frac: float, min_holdout: int,
                       min_benefit_pct: float, max_dd_worsen_pct: float, wf_folds: int,
                       scope: str = "ALL", big_winner_pct: float = 100.0) -> dict:
    pairs = _paired(cand_results, base_results)
    n = len(pairs)
    n_hold = int(math.ceil(n * holdout_frac)) if n else 0
    hold = pairs[n - n_hold:] if n_hold else []
    train = pairs[: n - n_hold]
    stats = paired_stats([c.net_pct - b.net_pct for c, b in hold])
    m_c = evaluate([c for c, _ in hold], big_winner_pct)
    m_b = evaluate([b for _, b in hold], big_winner_pct)
    tr_c = evaluate([c for c, _ in train], big_winner_pct)
    tr_b = evaluate([b for _, b in train], big_winner_pct)
    wf = walk_forward(pairs, wf_folds)
    dd_c, dd_b = m_c.get("max_drawdown_pct"), m_b.get("max_drawdown_pct")
    dd_ok = None
    if dd_c is not None and dd_b is not None:
        dd_ok = abs(dd_c) <= abs(dd_b) * (1.0 + max_dd_worsen_pct / 100.0) + 1e-9
    t = stats.get("t")
    sufficient = n_hold >= min_holdout and t is not None and abs(t) >= 2.0
    mean = stats.get("mean_diff_pct")
    wf_ok = wf.get("folds", 0) == 0 or wf["cand_fold_wins"] * 2 > wf["folds"]
    better = mean is not None and mean >= min_benefit_pct and (t or 0) >= 2.0
    if sufficient and better and dd_ok and wf_ok:
        status, action = VALIDATED, "paper test"
    elif sufficient:
        status, action = REJECTED, "reject"   # significantly worse, or better but too small / fails WF / DD
    else:
        status, action = INSUFFICIENT, "keep collecting"
    strength = "sufficient" if sufficient else "insufficient"
    verdict = ("better" if (mean or 0) > 0 else "worse" if (mean or 0) < 0 else "no different")
    dd_txt = ("while keeping drawdown within the approved limit" if dd_ok
              else "but with drawdown outside the approved limit" if dd_ok is False else "(drawdown not measurable)")
    text = (f"For setup scope {scope}, {candidate} produced {verdict} out-of-sample net expectancy than {baseline} "
            f"({stats.get('mean_diff_pct')} % per trade over {n_hold} unseen trades, 95 % CI "
            f"{stats.get('ci95_lo')}..{stats.get('ci95_hi')}), {dd_txt}. Evidence strength: {strength}. "
            f"Recommended action: {action}.")
    return {
        "scope": scope, "candidate": candidate, "baseline": baseline, "status": status, "action": action,
        "evidence_strength": strength, "sample_size": n, "holdout_n": n_hold, "train_n": len(train),
        "expected_net_benefit_pct": mean, "uncertainty": stats,
        "drawdown_impact_pct": None if dd_c is None or dd_b is None else round(dd_c - dd_b, 4),
        "drawdown_ok": dd_ok, "walk_forward": wf,
        "holdout_metrics": {"candidate": m_c, "baseline": m_b},
        "train_metrics": {"candidate": tr_c, "baseline": tr_b},
        "text": text,
    }


def paper_evidence(cand_results: Sequence[ReplayResult], base_results: Sequence[ReplayResult],
                   since_ms: int, min_trades: int) -> dict:
    """Paper phase: trades that ENTERED after the paper test started (never seen by validation)."""
    pairs = [(c, b) for c, b in _paired(cand_results, base_results) if c.entry_ts_ms >= since_ms]
    stats = paired_stats([c.net_pct - b.net_pct for c, b in pairs])
    ok = len(pairs) >= min_trades and (stats.get("mean_diff_pct") or 0) > 0
    return {"paper_n": len(pairs), "paper_stats": stats, "paper_ok": ok, "min_trades": min_trades}


def transition(rec: dict, new_status: str, actor: str, now_ms: int, note: str = "",
               paper: Optional[dict] = None, override: bool = False) -> dict:
    """
    New recommendation dict with the status change appended to its history.
    Raises ValueError for an illegal move. PAPER_TESTING / APPROVED need a named human
    actor (not 'system'); APPROVED needs passing paper evidence unless override=True,
    which is recorded. Nothing is ever applied (applied stays 0).
    """
    cur = rec.get("status") or PROPOSED
    if new_status not in TRANSITIONS.get(cur, set()):
        raise ValueError(f"illegal transition {cur} -> {new_status}")
    actor = (actor or "").strip()
    if new_status in HUMAN_ONLY and (not actor or actor.lower() == "system"):
        raise ValueError(f"{new_status} needs a named human approver")
    if new_status == APPROVED and not override and not (paper or {}).get("paper_ok"):
        raise ValueError("paper-test evidence is missing or not positive; approve with override to accept anyway")
    out = dict(rec)
    hist = list(out.get("history") or [])
    hist.append({"from": cur, "to": new_status, "by": actor or "system", "ts_ms": now_ms, "note": note,
                 "override": bool(override), "paper": paper or None})
    out.update(status=new_status, history=hist, updated_ms=now_ms, applied=0)
    if new_status == PAPER_TESTING:
        out["paper_started_ms"] = now_ms
    if new_status == APPROVED:
        out.update(approved_by=actor, approved_ms=now_ms, approval_note=note, approval_override=int(override))
    return out


def summarize_policies(metrics: Dict[str, dict]) -> List[dict]:
    """Rows for a policy comparison table, best expectancy first."""
    rows = [dict(policy=k, **{f: v.get(f) for f in (
        "n", "expectancy_pct", "win_rate", "median_pct", "avg_winner_pct", "avg_loser_pct", "max_drawdown_pct",
        "worst_losing_streak", "avg_mfe_capture", "big_winners_cut_short", "profit_to_loss", "risk_adjusted",
        "total_net_pnl")}) for k, v in metrics.items() if v.get("n")]
    return sorted(rows, key=lambda r: -(r["expectancy_pct"] or -1e9))
