"""
app/slippage_exit.py
────────────────────
Slippage Estimator — EXIT (SELL) side. The entry side (md:icare approval -> BUY estimate ->
md:exec REPORT) lives in run_slippage_estimator.build_estimate / handle_fill; this module does
the same for exits, so the SELL calibration buckets of app/slippage_calibration get fed.

  md:exec:exit_request (journal / circuit breaker)  ->  build_exit_estimate()
      SELL depth walk down the bid ladder for the requested units (estimate_slippage, SELL),
      reference = best bid at the request; the bucket's accepted calibration bias is added.
      Stale / missing / crossed / locked quote -> status STALE_QUOTE / NO_QUOTE / INVALID_BID_ASK,
      estimate_available = False: the "no estimate" is recorded, never fabricated, never joined.
  executor exit report (md:exec EXIT_REPORT / md:exec:exit_fill)  ->  join_exit_fill()
      -> app.slippage_calibration.join_fill with the SELL convention:
         actual = reference bid - avg fill   (positive = sold below the bid = worse)
         error  = actual - estimated         (positive = worse than the estimate; same as BUY)

Bucket separation: urgent exits (EMERGENCY execution policy, circuit-breaker / data-stale /
forced exits, optionally configured urgency levels) are calibrated in their own bucket
"SELL|LIQ|P20-100|SMALL|URGENT", so a forced dump into a thin book never shifts the bias of
ordinary SL / target / time exits ("SELL|LIQ|P20-100|SMALL", the plain spec bucket).

No I/O here — Redis wiring lives in run_slippage_estimator.py.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Dict, FrozenSet, Optional, Tuple

from app.order_executor.market import Quote
from app.slippage_calibration import CalibrationConfig, bucket_key, join_fill, lookup_calibration
from app.slippage_estimator import check_quote, estimate_slippage
from .utils import env_float

URGENT = "URGENT"
NORMAL = "NORMAL"
ESTIMATED = ("OK", "PARTIAL")         # estimate_slippage statuses that carry a priced depth walk


def _csv(v: str) -> FrozenSet[str]:
    return frozenset(x.strip().upper() for x in (v or "").split(",") if x.strip())


@dataclass(frozen=True)
class ExitSlippageConfig:
    max_quote_age_ms: int = 3000                                  # older quote at the request = no estimate
    urgent_policies: FrozenSet[str] = frozenset({"EMERGENCY"})   # execution_policy values
    urgent_levels: FrozenSet[str] = frozenset()                  # urgency values (e.g. HIGH); none by default
    urgent_reasons: FrozenSet[str] = frozenset({"CIRCUIT_BREAKER", "DATA_STALE"})
    urgent_reason_prefixes: Tuple[str, ...] = ("FORCED_",)
    join_window_ms: int = 120_000                                # fallback join: request within this of the executor receipt

    @staticmethod
    def from_env() -> "ExitSlippageConfig":
        d = ExitSlippageConfig()

        f = env_float

        age = f("SLIPPAGE_EXIT_MAX_QUOTE_AGE_SEC",
                f("SLIPPAGE_MAX_QUOTE_AGE_SEC", f("EXEC_MAX_QUOTE_AGE_SEC", d.max_quote_age_ms / 1000.0)))
        return ExitSlippageConfig(
            max_quote_age_ms=int(age * 1000),
            urgent_policies=_csv(os.getenv("SLIPPAGE_EXIT_URGENT_POLICIES", ",".join(sorted(d.urgent_policies)))),
            urgent_levels=_csv(os.getenv("SLIPPAGE_EXIT_URGENT_LEVELS", ",".join(sorted(d.urgent_levels)))),
            urgent_reasons=_csv(os.getenv("SLIPPAGE_EXIT_URGENT_REASONS", ",".join(sorted(d.urgent_reasons)))),
            urgent_reason_prefixes=tuple(sorted(_csv(os.getenv("SLIPPAGE_EXIT_URGENT_REASON_PREFIXES",
                                                               ",".join(d.urgent_reason_prefixes))))),
            join_window_ms=int(f("SLIPPAGE_EXIT_JOIN_WINDOW_SEC", d.join_window_ms / 1000.0) * 1000),
        )


def urgency_class(req: dict, cfg: ExitSlippageConfig = ExitSlippageConfig()) -> str:
    """URGENT for emergency-policy / breaker / data-stale / forced exits (and configured urgency levels)."""
    if str(req.get("execution_policy") or "").upper() in cfg.urgent_policies:
        return URGENT
    if str(req.get("urgency") or "").upper() in cfg.urgent_levels:
        return URGENT
    for k in ("reason", "primary_reason"):
        why = str(req.get(k) or "").upper()
        if why and (why in cfg.urgent_reasons or any(why.startswith(p) for p in cfg.urgent_reason_prefixes)):
            return URGENT
    return NORMAL


def exit_bucket(base: str, klass: str) -> str:
    """Plain SELL bucket for normal exits; '|URGENT' suffix keeps emergency exits apart."""
    return f"{base}|{URGENT}" if klass == URGENT else base


def build_exit_estimate(req: dict, q: Optional[Quote], now_ms: int,
                        calib: Optional[Dict[str, dict]] = None,
                        cfg: ExitSlippageConfig = ExitSlippageConfig(),
                        calib_cfg: CalibrationConfig = CalibrationConfig(), market: str = "") -> dict:
    """
    SELL estimate for one md:exec:exit_request at the moment of the request. `calib` maps
    bucket -> calibration record (only an ACCEPTED bias is applied). estimate_available False
    (status = quote check / estimate status) when the book cannot be priced.
    """
    qty = _f(req.get("qty")) or 0.0
    lot = _f(req.get("lot_size")) or 0.0
    lots, lot_size = (qty / lot, lot) if lot > 0 else (qty, 1.0)
    klass = urgency_class(req, cfg)
    out = {
        "ts_ms": now_ms,
        "kind": "EXIT",
        "side": "SELL",
        "trade_id": str(req.get("trade_id") or ""),
        "tradingsymbol": str(req.get("tradingsymbol") or "").upper(),
        "symbol": str(req.get("symbol") or ""),
        "request_ts_ms": int(_f(req.get("ts_ms")) or 0),
        "decision_exit_id": str(req.get("exit_id") or ""),
        "reason": str(req.get("reason") or ""),
        "primary_reason": str(req.get("primary_reason") or ""),
        "urgency": str(req.get("urgency") or ""),
        "execution_policy": str(req.get("execution_policy") or ""),
        "urgency_class": klass,
        "exec_mode": str(req.get("exec_mode") or ""),
        "qty": qty,
        "lot_size": lot,
        "request_bid": _f(req.get("bid")),
        "quote_ts_ms": q.ts_ms if q else None,
        "quote_age_ms": q.age_ms(now_ms) if q and (q.ts_ms or q.recv_ts_ms) else None,
        "decision": "EMERGENCY_EXIT_POLICY" if klass == URGENT else "EXIT",
        "estimate_available": False,
        "exit": {},
        "bucket": None,
        "calibration_bias_pct": 0.0,
        "reference_bid": None,
        "expected_slippage_per_unit": None,
        "expected_fill_price": None,
        "flags": [],
    }
    bad = check_quote(q, now_ms, cfg.max_quote_age_ms)
    out["quote_check"] = bad or "OK"
    if bad:
        out["status"] = bad                      # no estimate on a stale / missing / invalid book
        return out
    est = estimate_slippage(q, lots, lot_size, "SELL")
    out["exit"] = est
    out["status"] = est.get("status")
    out["flags"] = list(est.get("flags") or [])
    if est.get("status") not in ESTIMATED or est.get("slippage_per_unit") is None:
        return out
    ref = _f(est.get("best_price")) or q.bid
    visible = sum(sz for _px, sz in q.bid_levels) if q.bid_levels else q.bid_qty
    bucket = exit_bucket(bucket_key("SELL", est.get("spread_pct"), ref, qty, visible, calib_cfg, market=market), klass)
    cal = lookup_calibration(calib, bucket)           # tagged bucket, else its untagged base (|URGENT kept)
    bias = float(cal.get("bias_pct") or 0.0) if cal else 0.0
    exp_unit = float(est["slippage_per_unit"]) + ref * bias / 100.0
    out.update(estimate_available=True, bucket=bucket, calibration_bias_pct=bias, reference_bid=ref,
               market_tag=market, calibration_bucket=cal.get("used_bucket") if cal else None,
               expected_slippage_per_unit=round(exp_unit, 4), expected_fill_price=round(ref - exp_unit, 4),
               depth_units=(_f(est.get("filled_qty")) or 0.0) + (_f(est.get("unfilled_qty")) or 0.0))
    return out


def exit_fill_report(rep: dict) -> dict:
    """Executor exit report (app.order_executor.exit_engine.exit_report) -> join_fill's report shape."""
    return {
        "trade_id": rep.get("trade_id"),
        "option_symbol": rep.get("tradingsymbol"),
        "average_fill_price": rep.get("avg_price"),
        "filled_qty": rep.get("filled_qty"),
        "reference_price": rep.get("reference_bid"),      # executor's anchor bid (submission time)
        "remaining_lots": rep.get("remaining_qty"),       # only tested for > 0 (partial)
        "charges": rep.get("charges"),
    }


def join_exit_fill(estimate: dict, report: dict, calib_cfg: CalibrationConfig = CalibrationConfig()) -> Optional[dict]:
    """
    Exit estimate + executor exit report -> fill-error record (SELL), or None when the estimate
    was not available (stale / missing quote) or nothing was filled.
    """
    if not estimate.get("estimate_available"):
        return None
    adapted = {"entry": estimate.get("exit") or {}, "bucket": estimate.get("bucket"),
               "calibration_bias_pct": estimate.get("calibration_bias_pct"),
               "tradingsymbol": estimate.get("tradingsymbol")}
    adapted["entry"] = dict(adapted["entry"], side="SELL", best_price=estimate.get("reference_bid"))
    rec = join_fill(adapted, exit_fill_report(report), calib_cfg)
    if rec is None:
        return None
    rec.update(kind="EXIT", exit_id=report.get("exit_id"), exit_status=report.get("status"),
               reason=estimate.get("reason"), primary_reason=estimate.get("primary_reason"),
               urgency=estimate.get("urgency"), execution_policy=estimate.get("execution_policy"),
               urgency_class=estimate.get("urgency_class"), request_ts_ms=estimate.get("request_ts_ms"))
    return rec


def _f(v) -> Optional[float]:
    try:
        if v is None or v == "":
            return None
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if x == x and x not in (float("inf"), float("-inf")) else None
