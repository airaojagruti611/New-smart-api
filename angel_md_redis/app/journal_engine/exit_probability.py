"""
Exit-optimisation probability engine (spec Module 20 §4) + calibration (§8, §11).

Interpretable empirical model, first version as the spec recommends: frequencies over
recorded premium paths, with Wilson 95 % intervals and a sample-size guard.

Per trade and exit policy, label_trade() records:
  hit_fixed_stop          the fixed SL was touched while the policy held the trade
  reach[m]                +m % premium return reached while held
  before_stop[m]          +m % reached BEFORE the fixed SL was first touched (whole observed
                          path; independent of the trail = P(target before stop))
  reversal                gave back >= reversal_frac of a meaningful open profit (MFE >= first
                          milestone) by the exit
  preserved               kept >= preserve_frac of a meaningful open profit
  exceptional             exited at >= the top milestone (captured an exceptional trend)
  net_pct / net_pnl       the policy's net result after costs

estimate() turns labels into P(...) and E[net P&L | rule] with downside (10th percentile,
CVaR 10 %) and the share of net P&L that came from exceptional paths (so the rare 100 %+
winners are measured, not ignored).

Conditioning on X (entry context): buckets ALL -> f1=v1 -> f1=v1|f2=v2 (fields from
JE_CONTEXT_FIELDS); the most specific bucket with n >= min_samples is used, else ALL is
returned with sufficient = False. predict_at_entry() only uses trades that CLOSED before
the new trade's entry, so stored predictions are genuinely out-of-sample and can be
calibrated later (Brier score + reliability bins).
"""

from __future__ import annotations

import hashlib
import json
import math
import statistics
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from .exit_replay import ExitPolicy, ReplayResult, TradePath
from .path import usable

MODEL_KIND = "empirical_exit_prob"
MODEL_VERSION = "v1"


def wilson(k: int, n: int, z: float = 1.96) -> Tuple[Optional[float], Optional[float]]:
    if n <= 0:
        return None, None
    p = k / n
    den = 1.0 + z * z / n
    centre = (p + z * z / (2 * n)) / den
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return round(max(0.0, centre - half), 4), round(min(1.0, centre + half), 4)


def _mkey(m: float) -> str:
    return f"{m:g}"


def label_trade(tp: TradePath, policy: ExitPolicy, res: ReplayResult, milestones: Sequence[float],
                preserve_frac: float = 0.5, reversal_frac: float = 0.5) -> dict:
    entry = tp.entry_px
    fixed = entry * (1.0 - policy.sl_pct / 100.0)
    pts = [p for p in usable(tp.points) if p.ts_ms >= tp.entry_ts_ms]
    held = [p for p in pts if p.ts_ms <= res.exit_ts_ms]
    hi_held = max([p.bid for p in held] + [entry])
    stop_ts = next((p.ts_ms for p in pts if p.bid <= fixed), None)
    out = {"trade_id": tp.trade_id, "policy": policy.name, "entry_ts_ms": tp.entry_ts_ms,
           "context": dict(tp.context, regime=tp.regime) if tp.regime else dict(tp.context),
           "hit_fixed_stop": int(any(p.bid <= fixed for p in held)),
           "net_pct": res.net_pct, "net_pnl": res.net_pnl, "gross_pct": res.gross_pct,
           "path_max_pct": res.path_max_pct, "censored": int(res.censored)}
    reach, before = {}, {}
    for m in milestones:
        lvl = entry * (1.0 + m / 100.0)
        reach[_mkey(m)] = int(hi_held >= lvl)
        first = next((p.ts_ms for p in pts if p.bid >= lvl), None)
        before[_mkey(m)] = int(first is not None and (stop_ts is None or first < stop_ts))
    out["reach"], out["before_stop"] = reach, before
    first_m = min(milestones) if milestones else 0.0
    meaningful = res.mfe_held_pct >= first_m
    out["meaningful_profit"] = int(meaningful)
    out["reversal"] = int(meaningful and (res.mfe_held_pct - res.gross_pct) >= reversal_frac * res.mfe_held_pct)
    out["preserved"] = int(meaningful and res.gross_pct >= preserve_frac * res.mfe_held_pct)
    out["exceptional"] = int(res.gross_pct >= max(milestones)) if milestones else 0
    return out


def _p(k: int, n: int) -> dict:
    lo, hi = wilson(k, n)
    return {"p": round(k / n, 4) if n else None, "k": k, "n": n, "ci_lo": lo, "ci_hi": hi}


def estimate(labels: Sequence[dict], milestones: Sequence[float], min_samples: int,
             top_milestone: Optional[float] = None) -> dict:
    n = len(labels)
    out = {"n": n, "sufficient": n >= min_samples, "min_samples": min_samples}
    if not n:
        return out
    top = top_milestone if top_milestone is not None else (max(milestones) if milestones else 100.0)
    out["p_hit_fixed_stop"] = _p(sum(x["hit_fixed_stop"] for x in labels), n)
    out["p_reach"] = {_mkey(m): _p(sum(x["reach"][_mkey(m)] for x in labels), n) for m in milestones}
    out["p_before_stop"] = {_mkey(m): _p(sum(x["before_stop"][_mkey(m)] for x in labels), n) for m in milestones}
    mean_n = [x for x in labels if x["meaningful_profit"]]
    out["p_reversal_from_mfe"] = _p(sum(x["reversal"] for x in mean_n), len(mean_n))
    out["p_preserve_open_profit"] = _p(sum(x["preserved"] for x in mean_n), len(mean_n))
    out["p_exceptional_capture"] = _p(sum(x["exceptional"] for x in labels), n)
    pct = sorted(x["net_pct"] for x in labels)
    out["expected_net_pct"] = round(statistics.fmean(pct), 4)
    out["expected_net_pnl"] = round(statistics.fmean(x["net_pnl"] for x in labels), 2)
    k10 = max(1, int(math.ceil(n * 0.10)))
    out["downside_p10_pct"] = round(pct[min(k10 - 1, n - 1)], 4)
    out["downside_cvar10_pct"] = round(statistics.fmean(pct[:k10]), 4)
    total = sum(x["net_pnl"] for x in labels)
    exc = sum(x["net_pnl"] for x in labels if x["path_max_pct"] >= top)
    out["exceptional_paths"] = sum(1 for x in labels if x["path_max_pct"] >= top)
    out["exceptional_pnl_share"] = round(exc / total, 4) if abs(total) > 1e-9 else None
    out["censored"] = sum(x["censored"] for x in labels)
    return out


def bucket_keys(context: dict, fields: Sequence[str]) -> List[str]:
    """ALL, then progressively more specific context buckets (missing value stops the chain)."""
    keys, parts = ["ALL"], []
    for f in fields:
        v = str(context.get(f) or "").strip().upper()
        if not v:
            break
        parts.append(f"{f}={v}")
        keys.append("|".join(parts))
    return keys


def conditional_estimate(labels: Sequence[dict], context: dict, fields: Sequence[str],
                         milestones: Sequence[float], min_samples: int) -> Tuple[str, dict]:
    """Most specific bucket matching `context` with n >= min_samples (else ALL, insufficient)."""
    keys = bucket_keys(context, fields)
    by_key: Dict[str, List[dict]] = {k: [] for k in keys}
    for x in labels:
        own = set(bucket_keys(x.get("context") or {}, fields))
        for k in keys:
            if k in own:
                by_key[k].append(x)
    for k in reversed(keys):
        if len(by_key[k]) >= min_samples:
            return k, estimate(by_key[k], milestones, min_samples)
    return "ALL", estimate(by_key["ALL"], milestones, min_samples)


def predict_at_entry(history: Sequence[dict], entry_ts_ms: int, context: dict, fields: Sequence[str],
                     milestones: Sequence[float], min_samples: int, closed_ts_ms: Dict[str, int]) -> Tuple[str, dict]:
    """Prediction for a new trade from trades CLOSED before its entry only (no look-ahead)."""
    prior = [x for x in history if closed_ts_ms.get(x["trade_id"], 1 << 62) < entry_ts_ms]
    return conditional_estimate(prior, context, fields, milestones, min_samples)


def calibration(pairs: Iterable[Tuple[float, int]], bins: int = 10) -> dict:
    """Brier score, expected calibration error and reliability bins for (predicted p, outcome)."""
    ps = [(float(p), int(o)) for p, o in pairs if p is not None]
    n = len(ps)
    if not n:
        return {"n": 0}
    brier = sum((p - o) ** 2 for p, o in ps) / n
    base = sum(o for _, o in ps) / n
    table, ece = [], 0.0
    for b in range(bins):
        lo, hi = b / bins, (b + 1) / bins
        sel = [(p, o) for p, o in ps if (lo <= p < hi) or (b == bins - 1 and p == 1.0)]
        if not sel:
            continue
        mp = sum(p for p, _ in sel) / len(sel)
        ob = sum(o for _, o in sel) / len(sel)
        ece += len(sel) / n * abs(mp - ob)
        table.append({"bin": f"{lo:.1f}-{hi:.1f}", "n": len(sel), "mean_pred": round(mp, 4), "observed": round(ob, 4)})
    return {"n": n, "brier": round(brier, 4), "brier_climatology": round(base * (1 - base), 4),
            "ece": round(ece, 4), "bins": table}


def model_version_id(fields: Sequence[str], milestones: Sequence[float], min_samples: int,
                     policies: Sequence[ExitPolicy]) -> str:
    spec = json.dumps({"kind": MODEL_KIND, "v": MODEL_VERSION, "fields": list(fields),
                       "milestones": list(milestones), "min_samples": min_samples,
                       "policies": [p.to_dict() for p in policies]}, sort_keys=True)
    return f"{MODEL_KIND}-{MODEL_VERSION}-{hashlib.sha1(spec.encode()).hexdigest()[:10]}"
