"""
Trade Ranking — expected execution slippage (brief "16. Trade Execute" §27 feedback loop).

    Trade Ranking -> Order Executor -> actual fills -> Slippage Estimator (Module 19,
    md:slippage:calib:{bucket} bias learned from real fills) -> Trade Ranking

EV (economics.py) is net of charges but assumed a fill AT MID. Here: the round-trip cost per
lot vs mid of buying at the ask ladder and selling back at the bid ladder (Module 19's own
estimate_slippage on the live depth5 book), plus each side's ACCEPTED calibration bias (% of
mid, the same buckets the executor's slippage gate uses). economics subtracts it from EV.
Pure: the runner passes the quote and the calibration records.
"""

from __future__ import annotations

from typing import Dict, Optional, Tuple

from app.order_executor.market import Quote
from app.order_executor.slippage_gate import calibration_bias
from app.slippage_calibration import bucket_key
from app.slippage_estimator import estimate_slippage


def round_trip_slippage_per_lot(q: Optional[Quote], lots: int, lot_size: float,
                                calib: Optional[Dict[str, dict]] = None, market: str = "") -> Tuple[Optional[float], dict]:
    """(Rs per lot, detail). None when the book cannot price either side."""
    lots = max(int(lots or 0), 1)
    if q is None or not q.tradable or not lot_size or lot_size <= 0:
        return None, {"status": "NO_QUOTE"}
    qty = lots * lot_size
    detail: dict = {"lots": lots}
    total = 0.0
    for side in ("BUY", "SELL"):
        est = estimate_slippage(q, lots, lot_size, side=side)
        per_unit = est.get("cost_vs_mid_per_unit")
        if per_unit is None or est.get("status") != "OK":
            return None, {"status": f"{side}_{est.get('status')}", "lots": lots}
        depth = q.ask_units_within(float("inf")) if side == "BUY" else sum(x for _p, x in (q.bid_levels or [])) or q.bid_qty
        bucket = bucket_key(side, q.spread_pct, q.mid, qty, depth, market=market)
        bias_pct = calibration_bias(calib, bucket)
        unit = float(per_unit) + bias_pct / 100.0 * q.mid
        total += unit * lot_size
        detail[side.lower()] = {"vs_mid_per_unit": per_unit, "bucket": bucket, "bias_pct": bias_pct}
    detail["status"] = "OK"
    return round(max(total, 0.0), 2), detail
