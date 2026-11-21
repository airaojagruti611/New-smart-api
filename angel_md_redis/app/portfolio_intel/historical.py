"""
Historical Intelligence (spec "Portfolio Exposure Monitor" §5). Pure, no I/O.

  as-of join       trade entry -> the newest market snapshot taken AT OR BEFORE entry
                   (never a later one: no look-ahead)
  analogues        k nearest past states (z-scored Euclidean), only rows with
                   decision time < now; summary of their NET outcomes
  walk-forward     chronological folds: fit on the past, score on the next unseen
                   block; default model = empirical win rate per probability bucket
                   (shrunk to the train base rate)
  calibration      reliability table, Brier score, expected calibration error
  regime tracker   win rate / net PnL per volatility regime
  drift monitor    PSI on feature distributions + live win rate vs validated win
                   rate -> OK / DEGRADED / DISABLED and a confidence multiplier

Outcomes are NET (journal `pnl` is already after charges; slippage is in the
fill price). Everything degrades to status INSUFFICIENT_DATA instead of raising
when the sample is thin.
"""

from __future__ import annotations

import bisect
import math
import statistics
from typing import Callable, Dict, List, Mapping, Optional, Sequence, Tuple
from ..utils import finite_float

Row = Mapping[str, object]


# ── point-in-time join ──────────────────────────────────────────────────

def asof_join(trades: Sequence[Row], snapshots: Sequence[Row], ts_field: str = "entry_ts_ms",
              snap_ts_field: str = "ts_ms", max_gap_ms: Optional[int] = None,
              prefix: str = "mkt_") -> List[Dict[str, object]]:
    """
    Attach to every trade the newest snapshot with snapshot.ts <= trade.ts (strictly no later snapshot).
    Snapshot fields are copied with `prefix`; trades with no snapshot in range get mkt_ts_ms = None.
    """
    snaps = sorted((s for s in snapshots if finite_float(s.get(snap_ts_field)) is not None),
                   key=lambda s: finite_float(s.get(snap_ts_field)))
    keys = [finite_float(s.get(snap_ts_field)) for s in snaps]
    out = []
    for t in trades:
        ts = finite_float(t.get(ts_field))
        row = dict(t)
        row[prefix + "ts_ms"] = None
        if ts is not None and keys:
            i = bisect.bisect_right(keys, ts) - 1
            if i >= 0 and (max_gap_ms is None or ts - keys[i] <= max_gap_ms):
                for k, v in snaps[i].items():
                    row[prefix + k] = v
        out.append(row)
    return out


# ── analogues ───────────────────────────────────────────────────────────

def _zstats(rows: Sequence[Row], features: Sequence[str]) -> Dict[str, Tuple[float, float]]:
    st = {}
    for f in features:
        vals = [v for v in (finite_float(r.get(f)) for r in rows) if v is not None]
        if len(vals) >= 2:
            sd = statistics.pstdev(vals)
            st[f] = (statistics.fmean(vals), sd if sd > 0 else 1.0)
        elif vals:
            st[f] = (vals[0], 1.0)
    return st


def nearest_analogues(current: Mapping[str, object], history: Sequence[Row], features: Sequence[str],
                      k: int = 10, decision_ts: Optional[float] = None, ts_field: str = "entry_ts_ms",
                      outcome_field: str = "pnl", min_features: int = 1,
                      weights: Optional[Mapping[str, float]] = None) -> Dict[str, object]:
    """
    k most similar past rows to `current` on `features` (z-scored on the eligible history). Rows at or after
    `decision_ts` are excluded (no look-ahead). Categorical features (non-numeric) count 0 if equal else 1.
    """
    weights = weights or {}
    past = [r for r in history
            if decision_ts is None or (finite_float(r.get(ts_field)) is not None and finite_float(r.get(ts_field)) < decision_ts)]
    numeric = [f for f in features if finite_float(current.get(f)) is not None]
    categorical = [f for f in features if f not in numeric and current.get(f) not in (None, "")]
    if len(numeric) + len(categorical) < min_features or not past:
        return {"status": "INSUFFICIENT_DATA", "n": 0, "analogues": [], "eligible_history": len(past)}
    zs = _zstats(past, numeric)
    scored = []
    for r in past:
        d2, used = 0.0, 0
        for f in numeric:
            v = finite_float(r.get(f))
            if v is None or f not in zs:
                continue
            m, sd = zs[f]
            d2 += weights.get(f, 1.0) * ((float(current[f]) - m) / sd - (v - m) / sd) ** 2
            used += 1
        for f in categorical:
            if r.get(f) in (None, ""):
                continue
            d2 += weights.get(f, 1.0) * (0.0 if str(r.get(f)) == str(current.get(f)) else 1.0)
            used += 1
        if used >= min_features:
            scored.append((math.sqrt(d2 / used), r))
    scored.sort(key=lambda x: x[0])
    top = scored[:k]
    out = [r for _, r in top]
    pnl = [v for v in (finite_float(r.get(outcome_field)) for r in out) if v is not None]
    wins = [1.0 if v > 0 else 0.0 for v in pnl]
    return {
        "status": "OK" if out else "INSUFFICIENT_DATA",
        "n": len(out),
        "eligible_history": len(past),
        "mean_distance": round(statistics.fmean(d for d, _ in top), 4) if top else None,
        "win_rate": round(statistics.fmean(wins), 4) if wins else None,
        "avg_net_pnl": round(statistics.fmean(pnl), 2) if pnl else None,
        "analogues": [{"distance": round(d, 4), **{k2: r.get(k2) for k2 in (ts_field, "symbol", "side", outcome_field)}}
                      for d, r in top],
    }


# ── calibration ─────────────────────────────────────────────────────────

def _prob(v) -> Optional[float]:
    p = finite_float(v)
    if p is None:
        return None
    return p / 100.0 if p > 1.0 else p


def calibration(probs: Sequence[object], outcomes: Sequence[object], bins: int = 10) -> Dict[str, object]:
    """Reliability table (equal-width bins), Brier score and ECE. Probabilities may be 0..1 or 0..100."""
    pairs = [(p, 1.0 if finite_float(o) and finite_float(o) > 0 else 0.0) for p, o in zip((_prob(x) for x in probs), outcomes)
             if p is not None and finite_float(o) is not None]
    if not pairs:
        return {"status": "INSUFFICIENT_DATA", "n": 0, "bins": [], "brier": None, "ece": None}
    table = []
    ece = 0.0
    for b in range(bins):
        lo, hi = b / bins, (b + 1) / bins
        sel = [(p, y) for p, y in pairs if (lo <= p < hi) or (b == bins - 1 and p == 1.0)]
        if not sel:
            continue
        mp = statistics.fmean(p for p, _ in sel)
        obs = statistics.fmean(y for _, y in sel)
        ece += len(sel) / len(pairs) * abs(mp - obs)
        table.append({"bin": f"{lo:.1f}-{hi:.1f}", "n": len(sel), "predicted": round(mp, 4),
                      "observed": round(obs, 4), "gap": round(obs - mp, 4)})
    brier = statistics.fmean((p - y) ** 2 for p, y in pairs)
    return {"status": "OK", "n": len(pairs), "bins": table, "brier": round(brier, 6), "ece": round(ece, 6),
            "base_rate": round(statistics.fmean(y for _, y in pairs), 4)}


# ── walk-forward validation ─────────────────────────────────────────────

def bucket_model_fit(train: Sequence[Row], prob_field: str = "probability", outcome_field: str = "pnl",
                     edges: Sequence[float] = (0.0, 0.5, 0.65, 0.75, 0.85, 1.01), prior: float = 10.0
                     ) -> Dict[str, object]:
    """Empirical win rate per probability bucket, shrunk toward the train base rate with `prior` pseudo-trades."""
    ys = [(_prob(r.get(prob_field)), 1.0 if (finite_float(r.get(outcome_field)) or 0.0) > 0 else 0.0) for r in train
          if finite_float(r.get(outcome_field)) is not None]
    base = statistics.fmean(y for _, y in ys) if ys else 0.5
    rates = []
    for lo, hi in zip(edges, edges[1:]):
        sel = [y for p, y in ys if p is not None and lo <= p < hi]
        rates.append((sum(sel) + prior * base) / (len(sel) + prior))
    return {"edges": list(edges), "rates": rates, "base": base, "prob_field": prob_field}


def bucket_model_predict(model: Mapping, row: Row) -> float:
    p = _prob(row.get(model["prob_field"]))
    if p is None:
        return model["base"]
    edges = model["edges"]
    for i, (lo, hi) in enumerate(zip(edges, edges[1:])):
        if lo <= p < hi:
            return model["rates"][i]
    return model["base"]


def walk_forward(rows: Sequence[Row], ts_field: str = "entry_ts_ms", outcome_field: str = "pnl",
                 n_folds: int = 4, min_train: int = 30, min_test: int = 10,
                 fit: Callable[[Sequence[Row]], object] = bucket_model_fit,
                 predict: Callable[[object, Row], float] = bucket_model_predict,
                 embargo_ms: int = 0) -> Dict[str, object]:
    """
    Expanding-window chronological walk-forward: rows sorted by decision time, test blocks are the next
    unseen slices; train only on rows whose decision time is < test start - embargo (and whose outcome was
    known by then: exit_ts_ms < test start when present). Metrics per fold and pooled out-of-sample.
    """
    data = sorted((r for r in rows if finite_float(r.get(ts_field)) is not None and finite_float(r.get(outcome_field)) is not None),
                  key=lambda r: finite_float(r.get(ts_field)))
    n = len(data)
    if n < min_train + min_test:
        return {"status": "INSUFFICIENT_DATA", "n": n, "folds": [], "needed": min_train + min_test}
    test_size = max(min_test, (n - min_train) // max(1, n_folds))
    folds, oos_p, oos_y, oos_pnl = [], [], [], []
    start = min_train
    while start < n:
        test = data[start:start + test_size]
        if len(test) < min_test:
            break
        t0 = finite_float(test[0].get(ts_field))
        train = [r for r in data[:start] if finite_float(r.get(ts_field)) < t0 - embargo_ms
                 and (finite_float(r.get("exit_ts_ms")) is None or finite_float(r.get("exit_ts_ms")) < t0)]
        if len(train) < min_train:
            start += test_size
            continue
        model = fit(train)
        ps = [predict(model, r) for r in test]
        ys = [1.0 if finite_float(r.get(outcome_field)) > 0 else 0.0 for r in test]
        pnl = [finite_float(r.get(outcome_field)) for r in test]
        taken = [x for p, x in zip(ps, pnl) if p >= 0.5]
        folds.append({
            "train": len(train), "test": len(test),
            "test_from_ms": int(t0), "test_to_ms": int(finite_float(test[-1].get(ts_field))),
            "brier": round(statistics.fmean((p - y) ** 2 for p, y in zip(ps, ys)), 6),
            "hit_rate": round(statistics.fmean(1.0 if (p >= 0.5) == (y > 0) else 0.0 for p, y in zip(ps, ys)), 4),
            "win_rate": round(statistics.fmean(ys), 4),
            "taken": len(taken), "taken_net_pnl": round(sum(taken), 2),
            "all_net_pnl": round(sum(pnl), 2),
        })
        oos_p += ps
        oos_y += ys
        oos_pnl += pnl
        start += test_size
    if not folds:
        return {"status": "INSUFFICIENT_DATA", "n": n, "folds": []}
    return {
        "status": "OK", "n": n, "folds": folds,
        "oos": {"n": len(oos_y), "brier": round(statistics.fmean((p - y) ** 2 for p, y in zip(oos_p, oos_y)), 6),
                "win_rate": round(statistics.fmean(oos_y), 4),
                "net_pnl": round(sum(oos_pnl), 2),
                "calibration": calibration(oos_p, oos_y)},
    }


# ── regime-aware performance ────────────────────────────────────────────

def performance_by(rows: Sequence[Row], key: str, outcome_field: str = "pnl") -> Dict[str, Dict[str, object]]:
    groups: Dict[str, List[float]] = {}
    for r in rows:
        v = finite_float(r.get(outcome_field))
        if v is None:
            continue
        groups.setdefault(str(r.get(key) or "UNKNOWN"), []).append(v)
    return {k: {"trades": len(v), "win_rate": round(sum(1 for x in v if x > 0) / len(v), 4),
                "avg_net_pnl": round(statistics.fmean(v), 2), "total_net_pnl": round(sum(v), 2)}
            for k, v in sorted(groups.items())}


# ── drift ───────────────────────────────────────────────────────────────

def psi(expected: Sequence[object], actual: Sequence[object], bins: int = 10, eps: float = 1e-4) -> Optional[float]:
    """Population Stability Index of `actual` vs `expected` (quantile bins of expected). None if either is empty."""
    e = sorted(v for v in (finite_float(x) for x in expected) if v is not None)
    a = [v for v in (finite_float(x) for x in actual) if v is not None]
    if len(e) < 2 or not a:
        return None
    cuts = sorted({e[min(len(e) - 1, int(len(e) * i / bins))] for i in range(1, bins)})

    def dist(vals: Sequence[float]) -> List[float]:
        cnt = [0] * (len(cuts) + 1)
        for v in vals:
            cnt[bisect.bisect_right(cuts, v)] += 1
        return [max(c / len(vals), eps) for c in cnt]

    pe, pa = dist(e), dist(a)
    return round(sum((x - y) * math.log(x / y) for x, y in zip(pa, pe)), 6)


def drift_status(validated: Mapping[str, object], live_rows: Sequence[Row], features: Sequence[str],
                 reference_rows: Sequence[Row], outcome_field: str = "pnl", min_live: int = 20,
                 psi_warn: float = 0.10, psi_alert: float = 0.25, z_alert: float = 2.0) -> Dict[str, object]:
    """
    OK / DEGRADED / DISABLED (+ confidence_multiplier 1.0 / 0.5 / 0.0):
      PSI per feature (live vs validation reference): >= psi_warn DEGRADED, >= psi_alert on any feature DISABLED
      live win rate below the validated win rate by > z_alert standard errors -> DISABLED
    Fewer than `min_live` live trades -> INSUFFICIENT_DATA (multiplier 1.0, nothing to judge yet).
    """
    feat_psi = {f: psi([r.get(f) for r in reference_rows], [r.get(f) for r in live_rows]) for f in features}
    live_y = [1.0 if finite_float(r.get(outcome_field)) > 0 else 0.0 for r in live_rows if finite_float(r.get(outcome_field)) is not None]
    vwr = finite_float(validated.get("win_rate"))
    reasons: List[str] = []
    status = "OK"
    z = None
    if len(live_y) < min_live:
        return {"status": "INSUFFICIENT_DATA", "confidence_multiplier": 1.0, "live_trades": len(live_y),
                "psi": feat_psi, "reasons": ["LIVE_SAMPLE_TOO_SMALL"]}
    lwr = statistics.fmean(live_y)
    if vwr is not None and 0 < vwr < 1:
        se = math.sqrt(vwr * (1 - vwr) / len(live_y))
        z = round((lwr - vwr) / se, 3) if se > 0 else None
        if z is not None and z <= -z_alert:
            status = "DISABLED"
            reasons.append("LIVE_WIN_RATE_BELOW_VALIDATED")
        elif z is not None and z <= -z_alert / 2:
            status = "DEGRADED"
            reasons.append("LIVE_WIN_RATE_SOFT")
    for f, v in feat_psi.items():
        if v is None:
            continue
        if v >= psi_alert:
            status = "DISABLED"
            reasons.append(f"PSI_ALERT:{f}")
        elif v >= psi_warn and status == "OK":
            status = "DEGRADED"
            reasons.append(f"PSI_WARN:{f}")
        elif v >= psi_warn:
            reasons.append(f"PSI_WARN:{f}")
    mult = {"OK": 1.0, "DEGRADED": 0.5, "DISABLED": 0.0}[status]
    return {"status": status, "confidence_multiplier": mult, "live_trades": len(live_y),
            "live_win_rate": round(lwr, 4), "validated_win_rate": vwr, "win_rate_z": z,
            "psi": feat_psi, "reasons": reasons}


# ── offline report assembly ─────────────────────────────────────────────

ANALOGUE_FEATURES: Tuple[str, ...] = ("mkt_breadth_pct", "mkt_breadth_5m", "mkt_vol_percentile", "mkt_coverage_pct",
                                      "probability", "mkt_vol_regime", "side")
DRIFT_FEATURES: Tuple[str, ...] = ("probability", "spread_pct", "mkt_breadth_pct", "mkt_vol_percentile")


def build_model_doc(journal: Sequence[Row], snapshots: Sequence[Row], current: Optional[Mapping[str, object]],
                    now_ms: int, model_version: str, live_n: int = 30, min_trades: int = 40,
                    max_gap_ms: int = 15 * 60_000) -> Dict[str, object]:
    """
    md:portfolio:intel:model document from closed trades (NET pnl) + archived intel snapshots.
    Trades are as-of joined to the snapshot in force at entry (never a later one). The newest `live_n`
    trades are the "live" sample for the drift monitor; everything before them is the validation sample.
    `current` = headline fields of the current market state (breadth_pct, vol_percentile, ...) for analogues.
    """
    rows = asof_join(journal, snapshots, max_gap_ms=max_gap_ms)
    rows = sorted((r for r in rows if finite_float(r.get("entry_ts_ms")) is not None and finite_float(r.get("pnl")) is not None),
                  key=lambda r: finite_float(r.get("entry_ts_ms")))
    doc: Dict[str, object] = {"ts_ms": now_ms, "model_version": model_version, "trades": len(rows),
                              "with_market_state": sum(1 for r in rows if r.get("mkt_ts_ms") is not None)}
    if current:
        cur = {(k if k.startswith("mkt_") or k in ("probability", "side") else "mkt_" + k): v
               for k, v in current.items()}
        doc["evidence"] = nearest_analogues(cur, rows, ANALOGUE_FEATURES, k=10, decision_ts=now_ms)
    if len(rows) < min_trades:
        doc.update(status="INSUFFICIENT_DATA", needed=min_trades,
                   drift={"status": "INSUFFICIENT_DATA", "confidence_multiplier": 1.0,
                          "reasons": ["TOO_FEW_TRADES"]},
                   by_vol_regime=performance_by(rows, "mkt_vol_regime"))
        return doc
    split = len(rows) - live_n if len(rows) - live_n >= min_trades // 2 else len(rows)
    ref, live = rows[:split], rows[split:]
    wf = walk_forward(ref)
    if wf["status"] == "OK":
        vwr = wf["oos"]["win_rate"]
    else:
        vwr = statistics.fmean(1.0 if finite_float(r.get("pnl")) > 0 else 0.0 for r in ref) if ref else None
    doc.update(
        status="OK",
        walk_forward=wf,
        validated={"win_rate": vwr, "trades": len(ref)},
        calibration=calibration([r.get("probability") for r in ref], [r.get("pnl") for r in ref]),
        by_vol_regime=performance_by(rows, "mkt_vol_regime"),
        by_side_regime=performance_by(
            [{**r, "_k": f"{r.get('side')}|{r.get('mkt_vol_regime') or 'UNKNOWN'}"} for r in rows], "_k"),
        by_participation=performance_by(rows, "mkt_participation"),
        drift=drift_status({"win_rate": vwr}, live, DRIFT_FEATURES, ref) if live else
        {"status": "INSUFFICIENT_DATA", "confidence_multiplier": 1.0, "reasons": ["NO_LIVE_SAMPLE"]},
    )
    return doc


def rolling_vol_samples(ts_closes: Sequence[Tuple[int, float]], window: int, step: int,
                        bars_per_year: float) -> List[Dict[str, object]]:
    """Backfill own-history RV samples from archived 1-min closes: one sample every `step` bars."""
    from app.portfolio_intel.volatility import realised_vol
    out: List[Dict[str, object]] = []
    data = sorted(ts_closes)
    for i in range(window, len(data), max(1, step)):
        rv = realised_vol([c for _, c in data[i - window:i + 1]], bars_per_year)
        if rv is not None:
            out.append({"ts_ms": int(data[i][0]), "rv": round(rv, 6), "iv": None})
    return out
