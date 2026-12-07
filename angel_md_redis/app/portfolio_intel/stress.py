"""
Portfolio correlation clusters + stress test (spec "Portfolio Exposure Monitor" §6 / §12). Pure, no I/O.

The simple sum R_portfolio = sum(remaining loss to SL) assumes every stop fills at its trigger and
that positions are independent. Two things break that:

  gap risk         a long option's stop can fill well BELOW its trigger in a fast market.
                   Gap loss per position = min(current value, risk_to_sl + SL premium x gap% x qty)
                   (never more than the position is worth: a long option cannot lose more than that).
                   Pending entries: their reserved stop risk x (1 + gap%) capped at their capital.
  correlated loss  positions that move together (rho aligned >= threshold, app/correlation_risk:
                   daily returns, else intraday, else same-sector proxy) lose TOGETHER. Clusters are the
                   connected groups of aligned positions; the worst cluster's gap loss is reported.

Recommender use (warnings + REDUCE_SIZE only, never a block):
  stress_loss  > risk limit x stress_limit_mult       -> REDUCE_SIZE STRESS_LOSS_HIGH
  cluster_loss > risk limit x cluster_risk_pct / 100  -> REDUCE_SIZE CORRELATED_CLUSTER_RISK

`correlated_count` is the per-candidate test: how many open / pending / already-selected positions
are aligned with the candidate (WAIT CORRELATED_POSITION_LIMIT in the recommender).
"""

from __future__ import annotations

import math
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from app.correlation_risk import CorrelationModel, direction


def _f(v, default: Optional[float] = None) -> Optional[float]:
    try:
        if v is None or v == "":
            return default
        x = float(v)
    except (TypeError, ValueError):
        return default
    return x if math.isfinite(x) else default


def aligned(model: Optional[CorrelationModel], a: Tuple[str, str], b: Tuple[str, str],
            sectors: Mapping[str, str]) -> Tuple[Optional[float], str]:
    """(aligned correlation, source) of two (symbol, side) bets. Without a model: same sector and
    same direction -> 1.0 ("sector"), else None."""
    sa, da = a[0].upper(), direction(a[1])
    sb, db = b[0].upper(), direction(b[1])
    if model is None:
        same = sectors.get(sa) and sectors.get(sa) == sectors.get(sb)
        return (1.0, "sector") if (sa == sb or same) and da == db and da else (None, "unknown")
    rho, src = model.rho(sa, sb)
    if rho is None:
        return None, src
    return (rho * da * db if da and db else abs(rho)), src


def correlated_count(model: Optional[CorrelationModel], cand: Tuple[str, str], book: Sequence[Tuple[str, str]],
                     sectors: Mapping[str, str], threshold: float) -> Tuple[int, List[Dict[str, object]]]:
    """Positions in `book` aligned with `cand` at >= threshold (the same symbol on the opposite side
    is an opposite bet: never counted)."""
    out: List[Dict[str, object]] = []
    for b in book:
        al, src = aligned(model, cand, b, sectors)
        if al is not None and al >= threshold:
            out.append({"symbol": b[0].upper(), "side": b[1], "aligned": round(al, 4), "source": src})
    return len(out), out


def gap_loss(pos: Mapping, gap_pct: float) -> float:
    """Loss if the stop fills gap_pct below its trigger, capped at the position's current value."""
    qty = _f(pos.get("qty"), 0.0) or 0.0
    mark = _f(pos.get("mark"), _f(pos.get("entry_premium"), 0.0)) or 0.0
    risk = _f(pos.get("risk_to_sl"))
    value = max(mark * qty, 0.0)
    if risk is None:
        return round(value, 2)                      # no stop known: the whole value is at risk
    sl = max(mark - (risk / qty if qty > 0 else 0.0), 0.0)
    return round(min(value, max(risk, 0.0) + sl * qty * gap_pct / 100.0), 2)


def pending_gap_loss(p: Mapping, gap_pct: float) -> float:
    cap = max(_f(p.get("capital"), 0.0) or 0.0, 0.0)
    risk = max(_f(p.get("risk"), 0.0) or 0.0, 0.0)
    return round(min(cap, risk * (1.0 + gap_pct / 100.0)) if cap > 0 else risk * (1.0 + gap_pct / 100.0), 2)


def clusters(model: Optional[CorrelationModel], bets: Sequence[Tuple[str, str]], sectors: Mapping[str, str],
             threshold: float) -> List[List[int]]:
    """Connected groups (indices into bets) of pairwise-aligned bets (union-find)."""
    parent = list(range(len(bets)))

    def find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    for i in range(len(bets)):
        for j in range(i + 1, len(bets)):
            al, _ = aligned(model, bets[i], bets[j], sectors)
            if al is not None and al >= threshold:
                parent[find(i)] = find(j)
    groups: Dict[int, List[int]] = {}
    for i in range(len(bets)):
        groups.setdefault(find(i), []).append(i)
    return sorted(groups.values(), key=lambda g: (-len(g), g))


def stress_test(positions: Sequence[Mapping], pending: Sequence[Mapping], model: Optional[CorrelationModel],
                sectors: Mapping[str, str], gap_pct: float, threshold: float) -> Dict[str, object]:
    bets: List[Tuple[str, str]] = []
    losses: List[float] = []
    for p in positions:
        bets.append((str(p.get("symbol") or "").upper(), str(p.get("side") or "").upper()))
        losses.append(gap_loss(p, gap_pct))
    for p in pending:
        bets.append((str(p.get("symbol") or "").upper(), str(p.get("side") or "").upper()))
        losses.append(pending_gap_loss(p, gap_pct))
    groups = clusters(model, bets, sectors, threshold) if bets else []
    worst: List[int] = max(groups, key=lambda g: sum(losses[i] for i in g)) if groups else []
    cl = [{"members": [f"{bets[i][0]}:{bets[i][1]}" for i in g], "gap_loss": round(sum(losses[i] for i in g), 2)}
          for g in groups if len(g) > 1]
    return {
        "gap_pct": gap_pct,
        "positions": len(bets),
        "stress_loss": round(sum(losses), 2),
        "cluster_loss": round(sum(losses[i] for i in worst), 2) if worst else 0.0,
        "worst_cluster": [f"{bets[i][0]}:{bets[i][1]}" for i in worst],
        "clusters": cl,
    }
