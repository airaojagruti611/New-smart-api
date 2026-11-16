"""
app/slippage_calibration.py
───────────────────────────
Spec "Module 18: Slippage Estimator" §7 — measure actual slippage after every fill,
compare it with the pre-trade estimate, and recalibrate. No I/O.

  Actual slippage (per unit, positive = worse than the reference):
      BUY   Slip = P_fill(VWAP) - P_ask,ref        SELL  Slip = P_bid,ref - P_fill
      Slip% = Slip / P_ref x 100
  The reference is the quote captured when the estimate was made (decision time); the
  executor's own submission-time reference (its first ask) is reported alongside.
  Error = ActualSlippage - EstimatedSlippage  (kept in % of the reference: scale-free)

  Buckets (separate parameters, spec §7): side x liquidity (spread) x premium band x size
      BUY|LIQ|P20-100|SMALL ...

  Recalibration — never blindly after every trade:
      * at least `min_samples` errors in the bucket,
      * the newest `holdout` share is kept out of sample: the bias (mean error of the older
        part, clamped to +/- `max_bias_pct`) is ACCEPTED only when it lowers the holdout MAE,
      * flags UNDERESTIMATING / OVERESTIMATING when |mean error| > `flag_pct` with t > 2.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence


@dataclass(frozen=True)
class CalibrationConfig:
    min_samples: int = 30
    holdout: float = 0.3
    max_bias_pct: float = 2.0          # never shift an estimate by more than this % of the premium
    flag_pct: float = 0.1              # mean error beyond this (% of ref) with t > 2 -> flag
    keep_last: int = 500               # errors stored per bucket
    liquid_spread_pct: float = 0.5     # spread at decision <= this = LIQ
    large_depth_share: float = 0.5     # order qty > this share of the visible depth = LARGE


def actual_slippage(side: str, fill: Optional[float], reference: Optional[float]) -> Optional[Dict[str, float]]:
    """{per_unit, pct} vs the side's reference; None when either price is missing."""
    if fill is None or reference is None or reference <= 0 or fill <= 0:
        return None
    slip = fill - reference if side.upper() == "BUY" else reference - fill
    return {"per_unit": round(slip, 4), "pct": round(slip / reference * 100.0, 4)}


def premium_band(premium: Optional[float]) -> str:
    if premium is None or premium <= 0:
        return "PNA"
    if premium < 20:
        return "P0-20"
    if premium < 100:
        return "P20-100"
    if premium < 300:
        return "P100-300"
    return "P300+"


def bucket_key(side: str, spread_pct: Optional[float], premium: Optional[float],
               qty: Optional[float], depth_units: Optional[float], cfg: CalibrationConfig = CalibrationConfig()) -> str:
    liq = "LIQ" if spread_pct is not None and spread_pct <= cfg.liquid_spread_pct else "ILLIQ"
    size = "LARGE" if (qty and depth_units and depth_units > 0 and qty > depth_units * cfg.large_depth_share) \
        else "SMALL"
    return f"{side.upper()}|{liq}|{premium_band(premium)}|{size}"


def join_fill(estimate: dict, report: dict, cfg: CalibrationConfig = CalibrationConfig()) -> Optional[dict]:
    """
    One estimate (run_slippage_estimator's md:slippage record, `entry` side) + the executor's final
    report -> an error record, or None when nothing was filled / prices are missing.
    """
    entry = estimate.get("entry") or {}
    side = str(entry.get("side") or "BUY").upper()
    fill = _f(report.get("average_fill_price"))
    filled = _f(report.get("filled_qty")) or 0.0
    if fill is None or filled <= 0:
        return None
    ref_decision = _f(entry.get("best_price")) or (_f(entry.get("best_ask")) if side == "BUY" else _f(entry.get("best_bid")))
    act = actual_slippage(side, fill, ref_decision)
    if act is None:
        return None
    raw_unit = _f(entry.get("slippage_per_unit"))
    raw_unit = 0.0 if raw_unit is None else raw_unit           # depth-walk model only
    est_unit = raw_unit + ref_decision * (_f(estimate.get("calibration_bias_pct")) or 0.0) / 100.0
    est_pct = est_unit / ref_decision * 100.0
    sub_ref = _f(report.get("reference_price"))
    at_submit = actual_slippage(side, fill, sub_ref)
    mid = _f(entry.get("mid"))
    depth_units = (_f(entry.get("filled_qty")) or 0.0) + (_f(entry.get("unfilled_qty")) or 0.0)
    return {
        "trade_id": report.get("trade_id"),
        "tradingsymbol": report.get("option_symbol") or estimate.get("tradingsymbol"),
        "side": side,
        # the bucket chosen at estimate time (its bias was applied), else rebuilt from the estimate
        "bucket": estimate.get("bucket") or bucket_key(side, _f(entry.get("spread_pct")), ref_decision, filled,
                                                       depth_units or None, cfg),
        "reference_decision": ref_decision,
        "reference_submit": sub_ref,
        "fill_price": fill,
        "filled_qty": filled,
        "estimated_slippage_per_unit": round(est_unit, 4),
        "actual_slippage_per_unit": act["per_unit"],
        "actual_slippage_vs_submit": at_submit["per_unit"] if at_submit else None,
        "error_per_unit": round(act["per_unit"] - est_unit, 4),
        "error_pct": round(act["pct"] - est_pct, 4),            # vs the published (calibrated) estimate
        "model_error_pct": round(act["pct"] - raw_unit / ref_decision * 100.0, 4),   # recalibration input
        "mid_to_fill": round((fill - mid) if side == "BUY" else (mid - fill), 4) if mid else None,
        "improvement": act["per_unit"] < 0,
        "partial": (_f(report.get("remaining_lots")) or 0) > 0,
        "charges": (report.get("charges") or {}).get("total") if isinstance(report.get("charges"), dict)
        else _f(report.get("charges")),
    }


def update_stats(stats: Optional[dict], error_pct: float, cfg: CalibrationConfig = CalibrationConfig()) -> dict:
    """Append one error (in % of reference) to a bucket's stats {n, errors[]} (bounded)."""
    s = dict(stats or {})
    errs = list(s.get("errors") or [])
    errs.append(round(float(error_pct), 4))
    s["errors"] = errs[-cfg.keep_last:]
    s["n"] = int(s.get("n") or 0) + 1
    return s


def _mean(xs: Sequence[float]) -> float:
    return sum(xs) / len(xs) if xs else 0.0


def _mae(xs: Sequence[float], shift: float = 0.0) -> float:
    return sum(abs(x - shift) for x in xs) / len(xs) if xs else 0.0


def recalibrate(errors: Sequence[float], cfg: CalibrationConfig = CalibrationConfig(),
                current_bias_pct: float = 0.0) -> dict:
    """
    errors are (actual - estimated) slippage % RAW of the model estimate (bias not applied).
    Returns {status, bias_pct, n, mean_error_pct, mae_holdout_before, mae_holdout_after, flag}.
    status: INSUFFICIENT_DATA | ACCEPTED | REJECTED_OUT_OF_SAMPLE (bias kept at current_bias_pct).
    """
    n = len(errors)
    out = {"n": n, "bias_pct": current_bias_pct, "mean_error_pct": round(_mean(errors), 4), "flag": ""}
    if n >= 2:
        m = _mean(errors)
        sd = math.sqrt(sum((x - m) ** 2 for x in errors) / (n - 1))
        t = m / (sd / math.sqrt(n)) if sd > 0 else (math.inf if m else 0.0)
        if abs(m) > cfg.flag_pct and abs(t) > 2.0:
            out["flag"] = "UNDERESTIMATING" if m > 0 else "OVERESTIMATING"
    if n < max(cfg.min_samples, 2):
        out["status"] = "INSUFFICIENT_DATA"
        return out
    k = max(int(round(n * (1.0 - cfg.holdout))), 1)
    train, test = list(errors[:k]), list(errors[k:]) or list(errors[-1:])
    bias = max(-cfg.max_bias_pct, min(cfg.max_bias_pct, _mean(train)))
    before, after = _mae(test, current_bias_pct), _mae(test, bias)
    out.update(mae_holdout_before=round(before, 4), mae_holdout_after=round(after, 4))
    if after < before - 1e-12:
        out.update(status="ACCEPTED", bias_pct=round(bias, 4))
    else:
        out["status"] = "REJECTED_OUT_OF_SAMPLE"
    return out


def _f(v) -> Optional[float]:
    try:
        if v is None or v == "":
            return None
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None
