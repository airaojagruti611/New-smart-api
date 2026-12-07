"""
Module 20 exit learning on Fyers history (JOURNAL_FYERS_TEST_PLAN.md G3 / G5 / G6 / G8). Pure, no file I/O.

Inputs are Phase 2 outputs per exit rule: slim replay results (net %, net Rs, MFE, ...) and the
live exit_probability.label_trade() labels (prob.parquet), plus one context row per entry.

  estimate_frame()  the live exit_probability.estimate() computed on a DataFrame (vectorised,
                    tested equal to the live function): P(fixed stop), P(+m % reached while held),
                    P(+m % before the stop), P(reversal from MFE), P(profit preserved),
                    P(exceptional capture), E[net %], E[net Rs], 10th pct / CVaR 10 %, share of net
                    P&L from +100 % paths. Wilson 95 % intervals from the live wilson().
  calibration_rows() probabilities estimated on the earlier 70 % of the development trades,
                    scored on the later 30 % with the live calibration() (Brier, ECE), for the
                    unconditional estimate and per context field (does conditioning help?).
  verdicts()        live recommendation.validate_candidate() per scope x bucket x candidate vs
                    the baseline (what runs live), development period only.
  confirm_final()   ONE look at the locked final period for the candidates the development
                    period validated: paired difference with the live paired_stats().
"""

from __future__ import annotations

import math
from typing import Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from app.journal_engine.exit_probability import calibration, wilson
from app.journal_engine.recommendation import (INSUFFICIENT, REJECTED, VALIDATED, paired_stats,
                                               validate_candidate)

MILESTONES = (20.0, 40.0, 60.0, 100.0)
CALIB_TARGETS = ("before_40", "hit_fixed_stop", "reach_20")


def _p(k: int, n: int) -> dict:
    lo, hi = wilson(int(k), int(n))
    return {"p": round(k / n, 4) if n else None, "k": int(k), "n": int(n), "ci_lo": lo, "ci_hi": hi}


def estimate_frame(df: pd.DataFrame, min_samples: int, milestones: Sequence[float] = MILESTONES,
                   top_milestone: Optional[float] = None) -> dict:
    """Same keys and numbers as app.journal_engine.exit_probability.estimate()."""
    n = len(df)
    out = {"n": n, "sufficient": n >= min_samples, "min_samples": min_samples}
    if not n:
        return out
    top = top_milestone if top_milestone is not None else max(milestones)
    out["p_hit_fixed_stop"] = _p(df["hit_fixed_stop"].sum(), n)
    out["p_reach"] = {f"{m:g}": _p(df[f"reach_{int(m)}"].sum(), n) for m in milestones}
    out["p_before_stop"] = {f"{m:g}": _p(df[f"before_{int(m)}"].sum(), n) for m in milestones}
    mean = df[df["meaningful_profit"] == 1]
    out["p_reversal_from_mfe"] = _p(mean["reversal"].sum(), len(mean))
    out["p_preserve_open_profit"] = _p(mean["preserved"].sum(), len(mean))
    out["p_exceptional_capture"] = _p(df["exceptional"].sum(), n)
    pct = np.sort(df["net_pct"].to_numpy(float))
    out["expected_net_pct"] = round(float(pct.mean()), 4)
    out["expected_net_pnl"] = round(float(df["net_pnl"].mean()), 2)
    k10 = max(1, int(math.ceil(n * 0.10)))
    out["downside_p10_pct"] = round(float(pct[min(k10 - 1, n - 1)]), 4)
    out["downside_cvar10_pct"] = round(float(pct[:k10].mean()), 4)
    total = float(df["net_pnl"].sum())
    exc = df["path_max_pct"] >= top
    out["exceptional_paths"] = int(exc.sum())
    out["exceptional_pnl_share"] = round(float(df.loc[exc, "net_pnl"].sum()) / total, 4) if abs(total) > 1e-9 else None
    out["censored"] = int(df["censored"].astype(int).sum())
    return out


def flatten_estimate(est: dict) -> dict:
    """estimate dict -> flat row for Parquet / CSV."""
    row = {k: est.get(k) for k in ("n", "sufficient", "expected_net_pct", "expected_net_pnl", "downside_p10_pct",
                                   "downside_cvar10_pct", "exceptional_paths", "exceptional_pnl_share", "censored")}
    for name in ("p_hit_fixed_stop", "p_reversal_from_mfe", "p_preserve_open_profit", "p_exceptional_capture"):
        d = est.get(name) or {}
        row[name], row[f"{name}_lo"], row[f"{name}_hi"] = d.get("p"), d.get("ci_lo"), d.get("ci_hi")
    for grp, short in (("p_reach", "p_reach"), ("p_before_stop", "p_before")):
        for m, d in (est.get(grp) or {}).items():
            row[f"{short}_{m}"], row[f"{short}_{m}_lo"], row[f"{short}_{m}_hi"] = d.get("p"), d.get("ci_lo"), d.get("ci_hi")
    return row


def buckets(ctx: pd.DataFrame, fields: Sequence[str], min_n: int) -> List[Tuple[str, np.ndarray]]:
    """[('ALL', mask), ('field=VALUE', mask), ...] for values with >= min_n rows (UNKNOWN skipped)."""
    out = [("ALL", np.ones(len(ctx), bool))]
    for f in fields:
        if f not in ctx:
            continue
        for v, cnt in ctx[f].value_counts().items():
            if v == "UNKNOWN" or cnt < min_n:
                continue
            out.append((f"{f}={v}", (ctx[f] == v).to_numpy()))
    return out


def estimates(df: pd.DataFrame, ctx: pd.DataFrame, fields: Sequence[str], min_samples: int,
              min_bucket: int) -> List[dict]:
    """estimate_frame per bucket. df and ctx row-aligned."""
    return [{"bucket": name, **flatten_estimate(estimate_frame(df[mask], min_samples))}
            for name, mask in buckets(ctx, fields, min_bucket)]


def calibration_rows(df: pd.DataFrame, ctx: pd.DataFrame, fields: Sequence[str], min_samples: int,
                     test_frac: float = 0.3, targets: Sequence[str] = CALIB_TARGETS) -> List[dict]:
    """Earlier (1 - test_frac) of trades -> rates; later test_frac -> scored. A bucket rate is used only
    when its training n >= min_samples, else the unconditional rate (the live fallback)."""
    order = np.argsort(df["entry_ts_ms"].to_numpy(np.int64), kind="stable")
    n = len(order)
    n_test = int(math.ceil(n * test_frac))
    if n - n_test < min_samples or n_test < 10:
        return []
    tr, te = order[: n - n_test], order[n - n_test:]
    rows = []
    for t in targets:
        y = df[t].to_numpy(int)
        p_all = y[tr].mean()
        base = calibration([(p_all, int(o)) for o in y[te]])
        best = {"field": "ALL", "brier": base.get("brier"), "ece": base.get("ece")}
        per_field = {}
        for f in fields:
            if f not in ctx:
                continue
            col = ctx[f].to_numpy()
            rates = pd.Series(y[tr]).groupby(col[tr]).agg(["mean", "size"])
            rates = rates[rates["size"] >= min_samples]["mean"].to_dict()
            pred = [rates.get(v, p_all) for v in col[te]]
            c = calibration(zip(pred, y[te].tolist()))
            per_field[f] = c.get("brier")
            if c.get("brier") is not None and (best["brier"] is None or c["brier"] < best["brier"] - 1e-9):
                best = {"field": f, "brier": c["brier"], "ece": c.get("ece")}
        rows.append({"target": t, "train_n": len(tr), "test_n": len(te), "train_rate": round(float(p_all), 4),
                     "test_rate": round(float(y[te].mean()), 4), "brier_uncond": base.get("brier"),
                     "ece_uncond": base.get("ece"), "brier_climatology": base.get("brier_climatology"),
                     "best_field": best["field"], "brier_best": best["brier"], "ece_best": best["ece"],
                     "brier_by_field": per_field})
    return rows


def verdicts(results: Mapping[str, Sequence], base: str, masks: Sequence[Tuple[str, np.ndarray]],
             scope: str, cfg: Mapping[str, float], progress: Optional[Callable[[str], None]] = None) -> List[dict]:
    """validate_candidate for every candidate rule vs `base` in every bucket. `results[policy]` is a
    list of slim results aligned with the masks (same entry order for every policy)."""
    out = []
    base_res = results[base]
    for name, mask in masks:
        idx = np.flatnonzero(mask)
        if len(idx) * cfg["holdout_frac"] < cfg["min_holdout"]:
            continue
        b = [base_res[i] for i in idx]
        for cand, res in results.items():
            if cand == base:
                continue
            v = validate_candidate(cand, base, [res[i] for i in idx], b, cfg["holdout_frac"], int(cfg["min_holdout"]),
                                   cfg["min_benefit_pct"], cfg["max_dd_worsen_pct"], int(cfg["wf_folds"]),
                                   scope=f"{scope} / {name}")
            v["bucket"], v["entry_scope"] = name, scope
            out.append(v)
        if progress:
            progress(f"{scope} / {name}")
    return out


def confirm_final(cand: Sequence, base: Sequence, min_n: int) -> dict:
    """Final-period check: paired net % difference (candidate - baseline) on trades the selection never saw."""
    b = {x.trade_id: x for x in base}
    diffs = [c.net_pct - b[c.trade_id].net_pct for c in cand if c.trade_id in b]
    st = paired_stats(diffs)
    n = st.get("n", 0)
    if n < min_n:
        res = "TOO_FEW"
    elif (st.get("ci95_lo") or -1) > 0:
        res = "CONFIRMED"
    elif (st.get("ci95_hi") or 1) < 0:
        res = "REVERSED"
    else:
        res = "NOT_CONFIRMED"
    return {"result": res, **st}


def final_status(dev_status: str, final: Optional[dict]) -> Tuple[str, str]:
    """Status after the final look: only a development VALIDATED that the final period CONFIRMS stays
    VALIDATED (-> paper test). Nothing is ever applied."""
    if dev_status != VALIDATED:
        return dev_status, "reject" if dev_status == REJECTED else "keep collecting"
    r = (final or {}).get("result")
    if r == "CONFIRMED":
        return VALIDATED, "paper test"
    if r == "REVERSED":
        return REJECTED, "reject"
    return INSUFFICIENT, "keep collecting"


def false_positive_note(n_tests: int, alpha_one_sided: float = 0.025) -> str:
    exp = n_tests * alpha_one_sided
    return (f"{n_tests} rule x bucket comparisons were tested; by chance alone about {exp:.0f} could pass "
            f"the development test (t >= 2), which is why a pass must repeat on the locked final period.")
