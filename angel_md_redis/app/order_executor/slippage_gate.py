"""
Slippage gate (spec "Module 18: Slippage Estimator" §5–§6 applied at execution).

The Slippage Estimator's decision used to be advisory only: run_slippage_estimator.py
read md:icare in parallel with the executor and nothing consumed its decision. This
gate runs the SAME evaluation (app.slippage_estimator.evaluate_execution) inside the
executor, on the exact quote the executor is about to trade on — no race, no extra hop.

EXEC_SLIPPAGE_GATE_MODE
  off      not evaluated
  shadow   (default) evaluated and reported (SLIPPAGE_CHECK event, report `slippage_gate`);
           execution unchanged
  enforce  decision applied before the first order:
             REJECT                -> REJECTED_BEFORE_EXECUTION, reasons SLIPPAGE_<reason>
                                      (SLIPPAGE_COSTS_EXCEED_EDGE, SLIPPAGE_SLIPPAGE_ABOVE_LIMIT,
                                      SLIPPAGE_INSUFFICIENT_EXECUTION_DATA)
             WAIT_FOR_FRESH_QUOTE  -> wait like STALE_QUOTE (until the command TTL)
             REDUCE_OR_WAIT, 0 lots-> SLIPPAGE_WAIT: wait for liquidity (until the command TTL)
             REDUCE_QUANTITY /
             REDUCE_OR_WAIT        -> lots capped at the recommended lots (REDUCED_SLIPPAGE)
             every decision        -> price cap = min(executor cap, tick-rounded best ask + S_max)
                                      (the dynamic limit min(policy, trade economics, liquidity))

The bucket's ACCEPTED calibration bias (md:slippage:calib:{bucket}, passed in by the
runner as Context.slippage_calib) is added to the estimate, as in run_slippage_estimator.

No I/O here.
"""

from __future__ import annotations

from typing import Dict, List, Optional

from ..slippage_calibration import CalibrationConfig, bucket_key, lookup_calibration, market_tag
from ..slippage_estimator import SlippagePolicy, evaluate_execution
from .command import Context, ExecCommand
from .market import Quote

OFF, SHADOW, ENFORCE = "off", "shadow", "enforce"
WAIT_REASON = "SLIPPAGE_WAIT"

_POLICY: Optional[SlippagePolicy] = None


def _policy() -> SlippagePolicy:
    global _POLICY
    if _POLICY is None:
        _POLICY = SlippagePolicy.from_env()
    return _POLICY


def calibration_bias(calib: Optional[Dict[str, dict]], bucket: str) -> float:
    """ACCEPTED bias of the bucket, else of its untagged base bucket (|EXP / |HV fallback), else 0."""
    rec = lookup_calibration(calib, bucket)
    if not rec:
        return 0.0
    try:
        return float(rec.get("bias_pct") or 0.0)
    except (TypeError, ValueError):
        return 0.0


def evaluate_gate(cmd: ExecCommand, q: Optional[Quote], ctx: Context, now_ms: int, mode: str,
                  policy: Optional[SlippagePolicy] = None) -> Dict[str, object]:
    """
    {mode, enforced, decision, reasons, block_reasons, wait, max_lots, cap, s_max, binding,
     expected_slippage_per_unit, recommended_limit_price, net_expected_pnl, bucket, bias_pct}.
    block_reasons / wait / max_lots / cap only take effect when enforced.
    """
    mode = (mode or SHADOW).strip().lower()
    out: Dict[str, object] = {"mode": mode, "enforced": mode == ENFORCE}
    if mode not in (SHADOW, ENFORCE):
        out["mode"] = OFF
        return out
    pol = policy or _policy()
    visible = None
    if q is not None:
        visible = sum(sz for _px, sz in q.ask_levels) if q.ask_levels else q.ask_qty
    bucket = bucket_key("BUY", q.spread_pct if q else None, q.ask if q else None,
                        cmd.requested_lots * cmd.lot_size, visible, CalibrationConfig(),
                        market=market_tag(ctx.vol_regime, ctx.expiry_today))
    bias = calibration_bias(ctx.slippage_calib, bucket)
    ex = evaluate_execution(q, cmd.requested_lots, cmd.lot_size, now_ms, "BUY", pol,
                            gross_ev_per_lot=cmd.ev_per_lot, charges_total=cmd.charges_total,
                            calibration_bias_pct=bias, freeze_qty=cmd.freeze_qty, tick=cmd.tick)
    decision = str(ex.get("decision") or "")
    reasons: List[str] = list(ex.get("reasons") or [])
    limits = ex.get("limits") or {}
    out.update(decision=decision, reasons=reasons, bucket=bucket, bias_pct=bias,
               s_max=limits.get("s_max"), binding=limits.get("binding"),
               expected_slippage_per_unit=ex.get("expected_slippage_per_unit"),
               recommended_limit_price=ex.get("recommended_limit_price"),
               recommended_lots=ex.get("recommended_lots"), slice_lots=ex.get("slice_lots"),
               slices=ex.get("slices"), net_expected_pnl=ex.get("net_expected_pnl"),
               entry_cost=ex.get("entry_cost"), exit_cost=ex.get("exit_cost"))

    block: List[str] = []
    wait = False
    max_lots: Optional[int] = None
    if decision == "WAIT_FOR_FRESH_QUOTE":
        wait = True
    elif decision == "REJECT":
        block = [f"SLIPPAGE_{r}" for r in reasons] or ["SLIPPAGE_REJECT"]
    elif decision in ("REDUCE_QUANTITY", "REDUCE_OR_WAIT"):
        n = int(ex.get("recommended_lots") or 0)
        if n < 1:
            wait = True
        else:
            max_lots = n
    cap = ex.get("recommended_limit_price") if decision not in ("WAIT_FOR_FRESH_QUOTE",) else None
    out.update(block_reasons=block, wait=wait, max_lots=max_lots, cap=cap)
    return out
