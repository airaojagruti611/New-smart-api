"""
app/slippage_estimator.py
─────────────────────────
Module 19 — Slippage Estimator. Estimates the execution cost of a marketable
order BEFORE it is placed: best bid / ask, spread, and the VWAP fill price from
walking the visible order-book depth (up to 5 levels) for the order quantity.

  BUY  walks the ask ladder (ascending), SELL walks the bid ladder (descending).
  slippage per unit = VWAP fill - best price on that side (>= 0 = worse for us);
  total cost vs mid = (VWAP - mid) x filled  (BUY) — half-spread plus depth impact.
  Quantity the 5 levels cannot fill is reported as `unfilled_qty` (never priced).

Advisory only: nothing here places or blocks an order.

Spec "Module 18: Slippage Estimator" additions (evaluate_execution):
  * stale / missing / invalid (crossed or locked) quotes -> WAIT_FOR_FRESH_QUOTE, never an estimate
  * dynamic limit S_max = min(S_policy, S_trade_economics, S_liquidity) per unit
  * expected slippage = depth walk + calibration bias (app/slippage_calibration.py)
  * slice recommendation: whole lots the visible depth inside best +/- S_max can fill
  * NetExpectedPnL = Gross - EntryCost - ExitCost - Charges; <= min -> REJECT (COSTS_EXCEED_EDGE)
  * decision NORMAL / CONTROLLED_LIMIT / REDUCE_QUANTITY / REDUCE_OR_WAIT / REJECT /
    EMERGENCY_EXIT_POLICY (urgent exits are never held back for a better price)

No I/O here — Redis wiring lives in run_slippage_estimator.py.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence, Tuple

from app.order_executor.market import Quote
from app.order_executor.pricing import ceil_tick, floor_tick
from .utils import env_float

Level = Tuple[float, float]     # (price, units)


def walk_book(levels: Sequence[Level], qty: float, side: str) -> Dict[str, object]:
    """
    Consume `qty` units from `levels` (best first). Returns
    {filled_qty, unfilled_qty, vwap, worst_price, levels_used, cost}. vwap / worst_price None when nothing fills.
    """
    want = max(float(qty or 0.0), 0.0)
    remaining, cost, used, worst = want, 0.0, 0, None
    for px, sz in levels:
        if remaining <= 1e-9:
            break
        take = min(remaining, sz)
        if take <= 0 or px <= 0:
            continue
        cost += take * px
        remaining -= take
        used += 1
        worst = px
    filled = want - max(remaining, 0.0)
    return {
        "filled_qty": round(filled, 4),
        "unfilled_qty": round(max(remaining, 0.0), 4),
        "vwap": round(cost / filled, 4) if filled > 0 else None,
        "worst_price": worst,
        "levels_used": used,
        "cost": round(cost, 2),
    }


def _book(q: Quote, side: str) -> Tuple[List[Level], bool]:
    """(levels best-first, from_depth). Falls back to the single best level when no depth is published."""
    side = side.upper()
    if side == "BUY":
        lv = sorted(q.ask_levels, key=lambda x: x[0])
        if lv:
            return lv, True
        if q.ask and q.ask > 0 and q.ask_qty and q.ask_qty > 0:
            return [(q.ask, q.ask_qty)], False
    else:
        lv = sorted(q.bid_levels, key=lambda x: -x[0])
        if lv:
            return lv, True
        if q.bid and q.bid > 0 and q.bid_qty and q.bid_qty > 0:
            return [(q.bid, q.bid_qty)], False
    return [], False


def estimate_slippage(
    q: Optional[Quote], lots: float, lot_size: float, side: str = "BUY", reference: Optional[float] = None,
    max_slippage_pct: Optional[float] = None,
) -> Dict[str, object]:
    """
    Pre-trade slippage estimate for `lots` x `lot_size` units. `reference` (the approval premium) adds
    slippage_vs_ref_pct; `max_slippage_pct` adds `within_limit` (True when VWAP slippage vs best is inside it).
    Always returns a dict with `status` OK / PARTIAL (depth too thin) / NO_QUOTE / NO_DEPTH / BAD_QTY and `flags`.
    """
    side = (side or "BUY").upper()
    qty = _num(lots) * _num(lot_size)
    out: Dict[str, object] = {"side": side, "lots": _num(lots), "lot_size": _num(lot_size), "qty": qty, "flags": []}
    flags: List[str] = out["flags"]  # type: ignore[assignment]
    if qty <= 0:
        out["status"] = "BAD_QTY"
        return out
    if q is None or not q.tradable:
        out["status"] = "NO_QUOTE"
        if q is not None:
            out.update({"best_bid": q.bid, "best_ask": q.ask})
        return out

    levels, from_depth = _book(q, side)
    out.update({"best_bid": q.bid, "best_ask": q.ask, "mid": round(q.mid, 4), "spread": round(q.spread, 4),
                "spread_pct": round(q.spread_pct, 4)})
    if not levels:
        out["status"] = "NO_DEPTH"
        return out
    if not from_depth:
        flags.append("TOP_OF_BOOK_ONLY")

    w = walk_book(levels, qty, side)
    best = levels[0][0]
    sign = 1.0 if side == "BUY" else -1.0
    out.update(w)
    out["best_price"] = best
    out["status"] = "OK" if w["unfilled_qty"] <= 1e-9 else "PARTIAL"
    if out["status"] == "PARTIAL":
        flags.append("INSUFFICIENT_DEPTH")
    vwap = w["vwap"]
    if vwap is not None:
        slip = sign * (vwap - best)                         # per unit, vs the best price on our side
        out["slippage_per_unit"] = round(slip, 4)
        out["slippage_pct"] = round(slip / best * 100.0, 4)
        out["slippage_cost"] = round(slip * w["filled_qty"], 2)
        vs_mid = sign * (vwap - q.mid)                      # half-spread + depth impact
        out["cost_vs_mid_per_unit"] = round(vs_mid, 4)
        out["cost_vs_mid"] = round(vs_mid * w["filled_qty"], 2)
        out["cost_vs_mid_pct"] = round(vs_mid / q.mid * 100.0, 4)
        if reference and reference > 0:
            out["slippage_vs_ref_pct"] = round(sign * (vwap - reference) / reference * 100.0, 4)
        if max_slippage_pct is not None:
            out["within_limit"] = out["slippage_pct"] <= max_slippage_pct + 1e-9
            if not out["within_limit"]:
                flags.append("SLIPPAGE_ABOVE_LIMIT")
    return out


def round_trip_cost(entry: Dict[str, object], exit_: Dict[str, object]) -> Optional[float]:
    """Entry (BUY) cost vs mid + exit (SELL) cost vs mid, Rs; None when either side has no fill estimate."""
    a, b = entry.get("cost_vs_mid"), exit_.get("cost_vs_mid")
    if a is None or b is None:
        return None
    return round(float(a) + float(b), 2)


# ── Spec Module 18 (Slippage Estimator) §5–§6: quote checks, dynamic limit, slicing ──

STALE_QUOTE = "STALE_QUOTE"
INVALID_BID_ASK = "INVALID_BID_ASK"
NO_QUOTE = "NO_QUOTE"


@dataclass(frozen=True)
class SlippagePolicy:
    """
    S_max = min(S_policy, S_trade_economics, S_liquidity), per unit (Rs):
      S_policy     policy_pct of the reference (and policy_abs Rs when > 0)
      S_economics  econ_share x expected edge per unit, edge = (gross EV - charges) / lot size
                   (slippage may eat at most this share of the trade's advantage; no edge -> 0)
      S_liquidity  liq_spread_mult x current spread, at least one tick (what the book justifies)
    """
    policy_pct: float = 0.5
    policy_abs: float = 0.0
    econ_share: float = 0.25
    liq_spread_mult: float = 1.0
    tick: float = 0.05
    max_quote_age_ms: int = 3000          # same as the executor's EXEC_MAX_QUOTE_AGE_SEC
    moderate_spread_pct: float = 0.5      # above: controlled limit pricing / smaller slices
    wide_spread_pct: float = 2.0          # above: reduce quantity or wait
    depth_take: float = 1.0               # share of the visible depth inside the limit one slice may take
    max_lots_per_order: int = 10          # fallback when the freeze quantity is unknown
    min_net_pnl: float = 0.0              # NetExpectedPnL must stay above this

    @staticmethod
    def from_env() -> "SlippagePolicy":
        d = SlippagePolicy()

        f = env_float

        return SlippagePolicy(
            policy_pct=f("SLIPPAGE_MAX_PCT", f("EXEC_MAX_SLIPPAGE_PCT", d.policy_pct)),
            policy_abs=f("SLIPPAGE_MAX_ABS", d.policy_abs),
            econ_share=f("SLIPPAGE_ECON_SHARE", d.econ_share),
            liq_spread_mult=f("SLIPPAGE_LIQ_SPREAD_MULT", d.liq_spread_mult),
            max_quote_age_ms=int(f("SLIPPAGE_MAX_QUOTE_AGE_SEC", f("EXEC_MAX_QUOTE_AGE_SEC", 3.0)) * 1000),
            moderate_spread_pct=f("SLIPPAGE_MODERATE_SPREAD_PCT", d.moderate_spread_pct),
            wide_spread_pct=f("SLIPPAGE_WIDE_SPREAD_PCT", d.wide_spread_pct),
            depth_take=f("EXEC_DEPTH_TAKE", d.depth_take),
            max_lots_per_order=int(f("EXEC_MAX_LOTS_PER_ORDER", d.max_lots_per_order)),
            min_net_pnl=f("SLIPPAGE_MIN_NET_PNL", d.min_net_pnl),
        )


def check_quote(q: Optional[Quote], now_ms: int, max_age_ms: int) -> Optional[str]:
    """None when usable; else NO_QUOTE / STALE_QUOTE / INVALID_BID_ASK (no new entry until refreshed)."""
    if q is None:
        return NO_QUOTE
    if (not q.ts_ms and not q.recv_ts_ms) or (max_age_ms > 0 and q.age_ms(now_ms) > max_age_ms):
        return STALE_QUOTE
    if not q.bid or not q.ask or q.bid <= 0 or q.ask <= 0 or q.ask < q.bid:
        return INVALID_BID_ASK
    if q.ask == q.bid:
        return INVALID_BID_ASK          # locked book: no spread to price against
    return None


def dynamic_slippage_limit(
    reference: float, spread: Optional[float], policy: SlippagePolicy = SlippagePolicy(),
    edge_per_unit: Optional[float] = None,
) -> Dict[str, object]:
    """{s_policy, s_economics, s_liquidity, s_max, binding} per unit; unknown parts are skipped."""
    parts: Dict[str, Optional[float]] = {}
    pol = max(reference, 0.0) * max(policy.policy_pct, 0.0) / 100.0
    if policy.policy_abs and policy.policy_abs > 0:
        pol = min(pol, policy.policy_abs)
    parts["s_policy"] = round(pol, 4)
    parts["s_economics"] = None if edge_per_unit is None else round(max(edge_per_unit, 0.0) * policy.econ_share, 4)
    parts["s_liquidity"] = (None if spread is None or spread <= 0
                            else round(max(spread * policy.liq_spread_mult, policy.tick), 4))
    known = {k: v for k, v in parts.items() if v is not None}
    binding = min(known, key=lambda k: known[k])
    return dict(parts, s_max=known[binding], binding=binding)


def units_within(levels: Sequence[Level], limit_price: float, side: str) -> float:
    """Visible units a limit order at `limit_price` can take (BUY: asks <= limit, SELL: bids >= limit)."""
    if side.upper() == "BUY":
        return sum(sz for px, sz in levels if px <= limit_price + 1e-9)
    return sum(sz for px, sz in levels if px >= limit_price - 1e-9)


def slice_recommendation(
    total_lots: int, lot_size: float, units_in_limit: float, policy: SlippagePolicy = SlippagePolicy(),
    freeze_qty: Optional[float] = None,
) -> Dict[str, int]:
    """
    {slice_lots, slices}: the largest whole-lot slice the visible depth inside the slippage limit can
    fill (and below the freeze quantity), and how many such slices cover `total_lots`.
    """
    if lot_size <= 0 or total_lots <= 0:
        return {"slice_lots": 0, "slices": 0}
    cap = policy.max_lots_per_order
    if freeze_qty and freeze_qty > 0:
        cap = max(int(math.floor((freeze_qty - 1) / lot_size)), 1)
    depth = int(math.floor(max(units_in_limit, 0.0) * policy.depth_take / lot_size + 1e-9))
    n = max(min(total_lots, cap, depth), 0)
    return {"slice_lots": n, "slices": int(math.ceil(total_lots / n)) if n > 0 else 0}


def tick_limit_price(best: float, s_max: float, side: str, tick: float) -> float:
    """
    best +/- S_max on the tick grid, rounded so it never exceeds the slippage limit
    (BUY floor, SELL ceil), and never worse than marketable: a BUY limit is at least the
    best ask (on the tick), a SELL limit at most the best bid. 101.00 + 0.237 -> 101.20.
    """
    if side.upper() == "BUY":
        return max(floor_tick(best + max(s_max, 0.0), tick), ceil_tick(best, tick))
    px = max(best - max(s_max, 0.0), 0.0)
    return min(ceil_tick(px, tick), floor_tick(best, tick))


def net_expected_pnl(gross: Optional[float], entry_cost: Optional[float], exit_cost: Optional[float],
                     charges: Optional[float]) -> Optional[float]:
    """NetExpectedPnL = Gross - EntryCost - ExitCost - Charges (None when gross is unknown)."""
    if gross is None:
        return None
    return round(gross - (entry_cost or 0.0) - (exit_cost or 0.0) - (charges or 0.0), 2)


def evaluate_execution(
    q: Optional[Quote], lots: float, lot_size: float, now_ms: int, side: str = "BUY",
    policy: SlippagePolicy = SlippagePolicy(), gross_ev_per_lot: Optional[float] = None,
    charges_total: Optional[float] = None, calibration_bias_pct: float = 0.0,
    freeze_qty: Optional[float] = None, urgent_exit: bool = False, tick: Optional[float] = None,
) -> Dict[str, object]:
    """
    Spec Module 18 §5 decision for one proposed order. `calibration_bias_pct` (from
    app/slippage_calibration) is added to the depth-walk slippage estimate. `tick` = the contract's
    tick size (default policy.tick): the recommended limit price is always a valid exchange price,
    rounded INSIDE the limit (BUY down, SELL up) and never through the best quote. Returns the estimate
    plus {quote_check, limits, expected_slippage_per_unit, recommended_limit_price, slice_lots,
    slices, recommended_lots, net_expected_pnl, decision, reasons}.

    decision: NORMAL | CONTROLLED_LIMIT | REDUCE_QUANTITY | REDUCE_OR_WAIT | REJECT |
              WAIT_FOR_FRESH_QUOTE | EMERGENCY_EXIT_POLICY
    """
    side = (side or "BUY").upper()
    lots_i = max(int(_num(lots)), 0)
    reasons: List[str] = []
    bad = check_quote(q, now_ms, policy.max_quote_age_ms)
    out: Dict[str, object] = {"side": side, "lots": lots_i, "lot_size": _num(lot_size), "quote_check": bad or "OK"}
    if bad:
        out.update(decision="WAIT_FOR_FRESH_QUOTE" if not urgent_exit else "EMERGENCY_EXIT_POLICY",
                   reasons=[bad], recommended_lots=0)
        return out

    est = estimate_slippage(q, lots_i, lot_size, side)
    exit_est = estimate_slippage(q, lots_i, lot_size, "SELL") if side == "BUY" else None
    out["estimate"] = est
    best = q.ask if side == "BUY" else q.bid
    lot = _num(lot_size)
    edge = None
    if gross_ev_per_lot is not None and lot > 0:
        per_lot_ch = (charges_total or 0.0) / lots_i if lots_i > 0 else 0.0
        edge = (gross_ev_per_lot - per_lot_ch) / lot
    limits = dynamic_slippage_limit(best, q.spread, policy, edge)
    out["limits"] = limits
    s_max = float(limits["s_max"])

    raw = est.get("slippage_per_unit")
    exp_slip = None if raw is None else round(float(raw) + best * calibration_bias_pct / 100.0, 4)
    out["expected_slippage_per_unit"] = exp_slip
    out["calibration_bias_pct"] = calibration_bias_pct
    limit_px = tick_limit_price(best, s_max, side, tick if tick and tick > 0 else policy.tick)
    out["recommended_limit_price"] = limit_px
    levels, _ = _book(q, side)
    sl = slice_recommendation(lots_i, lot, units_within(levels, limit_px, side), policy, freeze_qty)
    out.update(sl)

    entry_cost = est.get("cost_vs_mid")
    exit_cost = exit_est.get("cost_vs_mid") if exit_est else None
    gross = gross_ev_per_lot * lots_i if gross_ev_per_lot is not None else None
    net = net_expected_pnl(gross, entry_cost, exit_cost, charges_total) if side == "BUY" else None
    out.update(entry_cost=entry_cost, exit_cost=exit_cost, charges=charges_total, net_expected_pnl=net)

    spread_pct = q.spread_pct or 0.0
    rec_lots = lots_i
    if urgent_exit and side == "SELL":
        decision = "EMERGENCY_EXIT_POLICY"          # never wait for a perfect price on an urgent exit
    elif est.get("status") not in ("OK", "PARTIAL") or exp_slip is None:
        decision, rec_lots = "REJECT", 0
        reasons.append("INSUFFICIENT_EXECUTION_DATA")
    elif exp_slip > s_max + 1e-9:
        if sl["slice_lots"] >= 1:
            decision, rec_lots = "REDUCE_QUANTITY", sl["slice_lots"]
        else:
            decision, rec_lots = "REJECT", 0
        reasons.append("SLIPPAGE_ABOVE_LIMIT")
    elif net is not None and net <= policy.min_net_pnl:
        decision, rec_lots = "REJECT", 0
        reasons.append("COSTS_EXCEED_EDGE")
    elif spread_pct > policy.wide_spread_pct or est.get("status") == "PARTIAL":
        decision = "REDUCE_OR_WAIT"
        rec_lots = min(lots_i, sl["slice_lots"]) if sl["slice_lots"] else 0
        reasons.append("WIDE_SPREAD" if spread_pct > policy.wide_spread_pct else "INSUFFICIENT_DEPTH")
    elif spread_pct > policy.moderate_spread_pct or sl["slices"] > 1 or "TOP_OF_BOOK_ONLY" in est.get("flags", []):
        decision = "CONTROLLED_LIMIT"
    else:
        decision = "NORMAL"
    out.update(decision=decision, reasons=reasons, recommended_lots=rec_lots)
    return out


def _num(v) -> float:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return 0.0
    return x if math.isfinite(x) else 0.0
