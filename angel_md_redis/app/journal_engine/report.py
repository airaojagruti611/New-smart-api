"""
Per-trade learning report (spec Module 20 §10).

Spec example: entry 100, peak 165, actual exit 145 -> gross premium return +45 %,
MFE +65 %, capture 45 / 65 = 0.69, give-back 20 points (20 % of entry).

The report answers the spec's questions and keeps ACTUAL results apart from
HYPOTHETICAL replay results:
  exit_cause          trailing stop / fixed stop / target / time / other
  trend_at_exit       trend / momentum as recorded at the last in-trade snapshot
  better_alternative  best replayed policy vs the actual exit (hypothetical)
  exit_justification  IV change, theta, spread and OI change entry -> exit
  fill_vs_estimate    actual exit fill vs the bid seen when the exit was triggered
  analogue            comparable historical trades and how reliable that comparison is
"""

from __future__ import annotations

import datetime as dt
from typing import List, Optional, Sequence
from ..utils import safe_float

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))

EXIT_CLASS = {"TRAILING_STOP": "trailing stop", "SL": "fixed stop", "FIXED_SL": "fixed stop", "TARGET": "target",
              "TIME": "time stop", "EOD": "end of day"}


def ist(ts_ms) -> Optional[str]:
    t = safe_float(ts_ms)
    if not t:
        return None
    return dt.datetime.fromtimestamp(t / 1000.0, IST).strftime("%Y-%m-%d %H:%M:%S IST")


def premium_summary(entry: float, peak: float, exit_px: float) -> dict:
    gross = (exit_px / entry - 1.0) * 100.0
    mfe = (peak / entry - 1.0) * 100.0
    return {
        "entry_premium": entry, "peak_premium": peak, "actual_exit_premium": exit_px,
        "gross_premium_return_pct": round(gross, 4),
        "mfe_pct": round(mfe, 4),
        "mfe_capture": round(gross / mfe, 4) if mfe > 1e-9 else None,
        "giveback_points": round(peak - exit_px, 4),
        "giveback_pct_of_entry": round((peak - exit_px) / entry * 100.0, 4),
    }


def _change(a, b) -> Optional[float]:
    a, b = safe_float(a), safe_float(b)
    return None if a is None or b is None else round(b - a, 6)


def build_report(trade: dict, outcome: dict, counterfactuals: Sequence[dict], snapshots: Sequence[dict],
                 events: Sequence[dict], analogue: Optional[dict] = None, analogue_bucket: str = "") -> dict:
    entry = safe_float(trade.get("entry_premium")) or 0.0
    exit_px = safe_float(trade.get("exit_premium")) or entry
    peak = safe_float(outcome.get("max_premium")) or max(entry, exit_px)
    inside = [s for s in snapshots if s.get("phase") != "POST_EXIT"]
    first, last = (inside[0], inside[-1]) if inside else ({}, {})
    reason = str(trade.get("exit_reason") or "")
    base_reason = reason.split("+")[0]
    actual = premium_summary(entry, peak, exit_px) if entry else {}
    actual.update({"net_pnl": outcome.get("net_pnl"), "net_pct": outcome.get("net_pct"),
                   "peak_ts": ist(outcome.get("max_premium_ts_ms")), "trough_premium": outcome.get("min_premium"),
                   "trough_ts": ist(outcome.get("min_premium_ts_ms")), "exit_reason": reason,
                   "entry_ts": ist(trade.get("entry_ts_ms")), "exit_ts": ist(trade.get("exit_ts_ms"))})
    trend = str(last.get("trend_strength") or "") or None
    strong = None if trend is None else trend.upper() in ("STRONG", "EXPLOSIVE")
    hyp = [{"policy": c.get("policy"), "exit_px": c.get("exit_px"), "exit_reason": c.get("exit_reason"),
            "net_pct": c.get("net_pct"), "net_pnl": c.get("net_pnl"), "capture_ratio": c.get("capture_ratio"),
            "censored": c.get("censored"), "kind": "HYPOTHETICAL"} for c in counterfactuals]
    best = max(hyp, key=lambda c: safe_float(c["net_pct"]) or -1e9) if hyp else None
    act_net = safe_float(outcome.get("net_pct"))
    better = None
    if best is not None and act_net is not None:
        better = {"policy": best["policy"], "hypothetical_net_pct": best["net_pct"],
                  "actual_net_pct": act_net, "improvement_pct": round((safe_float(best["net_pct"]) or 0) - act_net, 4),
                  "would_capture_more": (safe_float(best["net_pct"]) or 0) > act_net + 1e-9}
    just = {
        "iv_change": _change(first.get("iv"), last.get("iv")),
        "theta_at_exit": safe_float(last.get("theta")),
        "spread_pct_entry": safe_float(first.get("spread_pct")), "spread_pct_exit": safe_float(last.get("spread_pct")),
        "oi_change": _change(first.get("oi"), last.get("oi")),
        "liquidity_entry": safe_float(first.get("liquidity_score")), "liquidity_exit": safe_float(last.get("liquidity_score")),
    }
    flags: List[str] = []
    if (just["iv_change"] or 0) < 0:
        flags.append("IV_FELL")
    if just["spread_pct_entry"] is not None and just["spread_pct_exit"] is not None \
            and just["spread_pct_exit"] > just["spread_pct_entry"] * 1.5:
        flags.append("SPREAD_WIDENED")
    if (just["oi_change"] or 0) < 0:
        flags.append("OI_FELL")
    just["deterioration_flags"] = flags
    trig_bid = None
    for e in reversed(list(events)):
        if e.get("event_type") in ("EXIT_REQUEST", "EXIT_TRIGGER"):
            p = e.get("payload_json") or {}
            if isinstance(p, dict):
                trig_bid = safe_float(p.get("bid"))
            break
    fill = {"trigger_bid": trig_bid, "exit_fill": exit_px,
            "slippage_pct": round((exit_px / trig_bid - 1.0) * 100.0, 4) if trig_bid else None}
    fill["materially_worse"] = None if fill["slippage_pct"] is None else fill["slippage_pct"] < -1.0
    an = None
    if analogue is not None:
        an = {"bucket": analogue_bucket, "n": analogue.get("n"), "sufficient": analogue.get("sufficient"),
              "expected_net_pct": analogue.get("expected_net_pct"),
              "reliability": "reliable sample" if analogue.get("sufficient") else
              f"insufficient sample (n={analogue.get('n')} < {analogue.get('min_samples')}) — treat as anecdotal"}
    return {
        "trade_id": trade.get("trade_id"), "symbol": trade.get("symbol"), "tradingsymbol": trade.get("tradingsymbol"),
        "actual": actual,
        "exit_cause": {"reason": reason, "class": EXIT_CLASS.get(base_reason, "other exit rule")},
        "trend_at_exit": {"trend_strength": trend, "strong": strong, "st_bias": last.get("st_bias"),
                          "direction_score": safe_float(last.get("direction_score"))},
        "better_alternative": better,
        "exit_justification": just,
        "fill_vs_estimate": fill,
        "post_exit": {k: outcome.get(k) for k in ("post_exit_available", "post_exit_max", "missed_upside_pct")},
        "analogue": an,
        "hypothetical": hyp,
        "note": "actual = recorded fills; hypothetical = replay of the same premium path under other exit rules",
    }


def render_text(rep: dict) -> str:
    a = rep.get("actual") or {}
    lines = [f"Trade {rep.get('trade_id')}  {rep.get('tradingsymbol')}",
             f"  ACTUAL  entry {a.get('entry_premium')}  peak {a.get('peak_premium')} ({a.get('peak_ts')})  "
             f"exit {a.get('actual_exit_premium')}  gross {a.get('gross_premium_return_pct')} %  "
             f"net {a.get('net_pnl')} ({a.get('net_pct')} %)  capture {a.get('mfe_capture')}",
             f"  exit cause: {rep['exit_cause']['class']} ({rep['exit_cause']['reason']}); "
             f"trend at exit: {rep['trend_at_exit']['trend_strength']}"]
    b = rep.get("better_alternative")
    if b:
        lines.append(f"  best replayed policy: {b['policy']} {b['hypothetical_net_pct']} % vs actual "
                     f"{b['actual_net_pct']} % (HYPOTHETICAL)")
    lines.append(f"  deterioration: {rep['exit_justification']['deterioration_flags']}; "
                 f"fill vs trigger bid: {rep['fill_vs_estimate']['slippage_pct']} %")
    if rep.get("analogue"):
        lines.append(f"  analogue {rep['analogue']['bucket']}: {rep['analogue']['reliability']}")
    for h in rep.get("hypothetical") or []:
        lines.append(f"    [HYPOTHETICAL] {h['policy']}: exit {h['exit_px']} ({h['exit_reason']}) net {h['net_pct']} %")
    return "\n".join(lines)
