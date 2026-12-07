"""
Phases 3-4 — baseline models, LightGBM, calibration and walk-forward validation.

Walk-forward by calendar month (never shuffled): to score month M a model is trained ONLY on
months before M. Every reported number is out-of-sample (OOS).

Models
  prior     the training win rate (the "no skill" reference)
  bucket    empirical-Bayes win rate per (side, strike_offset, gate_htf_ok, gate_volume_ok),
            shrunk toward the prior with K pseudo-trades (interpretable, like strike_learning)
  logit     logistic regression on one-hot categories + standardised numbers
  lgbm      LightGBM classifier (win / loss under the base exit rule), isotonic-calibrated on the
            last training month; + LightGBM regressor for expected net % (strike choice)

Money metric (what matters): expectancy of the top TOP_FRAC of each month by score vs all trades.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from .features import CAT_FEATURES, FEATURES, NUM_FEATURES, month_of

BUCKET_KEYS = ["side", "strike_offset", "gate_htf_ok", "gate_volume_ok"]
BUCKET_K = 20.0
TOP_FRAC = 0.2
SEED = 7

LGBM_CLF = dict(n_estimators=300, learning_rate=0.03, num_leaves=15, min_child_samples=40, subsample=0.8,
                subsample_freq=1, colsample_bytree=0.8, reg_lambda=1.0, random_state=SEED, verbose=-1)
LGBM_REG = dict(LGBM_CLF, objective="huber")


# ── data alignment ─────────────────────────────────────────────────────────

def categories_of(x: pd.DataFrame) -> Dict[str, List[str]]:
    return {c: sorted(map(str, x[c].astype(str).unique())) for c in CAT_FEATURES}


def align(x: pd.DataFrame, cats: Dict[str, List[str]]) -> pd.DataFrame:
    """Same category lists as training (unseen values -> NaN), so LightGBM codes match."""
    x = x.copy()
    for c in CAT_FEATURES:
        x[c] = pd.Categorical(x[c].astype(str), categories=cats[c])
    return x


# ── models ─────────────────────────────────────────────────────────────────

def bucket_fit(raw: pd.DataFrame, y: pd.Series) -> dict:
    prior = float(y.mean())
    key = raw[BUCKET_KEYS].astype(str).agg("|".join, axis=1)
    g = pd.DataFrame({"k": key, "y": y.astype(float)}).groupby("k")["y"].agg(["sum", "count"])
    table = ((g["sum"] + BUCKET_K * prior) / (g["count"] + BUCKET_K)).to_dict()
    return {"prior": prior, "table": table}


def bucket_predict(m: dict, raw: pd.DataFrame) -> np.ndarray:
    key = raw[BUCKET_KEYS].astype(str).agg("|".join, axis=1)
    return key.map(m["table"]).fillna(m["prior"]).to_numpy(float)


def logit_fit(x: pd.DataFrame, y: pd.Series):
    from sklearn.compose import ColumnTransformer
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler
    pre = ColumnTransformer([
        ("cat", OneHotEncoder(handle_unknown="ignore", min_frequency=20), CAT_FEATURES),
        ("num", Pipeline([("imp", SimpleImputer(strategy="median", keep_empty_features=True)),
                          ("sc", StandardScaler())]), NUM_FEATURES),
    ])
    m = Pipeline([("pre", pre), ("lr", LogisticRegression(C=0.3, max_iter=3000))])
    xx = x.copy()
    for c in CAT_FEATURES:
        xx[c] = xx[c].astype(str)
    m.fit(xx, y.astype(int))
    return m


def logit_predict(m, x: pd.DataFrame) -> np.ndarray:
    xx = x.copy()
    for c in CAT_FEATURES:
        xx[c] = xx[c].astype(str)
    return m.predict_proba(xx)[:, 1]


@dataclass
class LgbmModel:
    clf: object
    reg: object
    iso: Optional[object]
    cats: Dict[str, List[str]]

    def predict(self, x: pd.DataFrame) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
        xa = align(x[FEATURES], self.cats)
        raw = self.clf.predict_proba(xa)[:, 1]
        cal = self.iso.predict(raw) if self.iso is not None else raw
        return raw, np.asarray(cal, float), self.reg.predict(xa)


def lgbm_fit(x: pd.DataFrame, y: pd.Series, y_net: pd.Series, months: pd.Series) -> LgbmModel:
    import lightgbm as lgb
    from sklearn.isotonic import IsotonicRegression
    cats = categories_of(x)
    xa = align(x, cats)
    ms = sorted(months.unique())
    iso = None
    if len(ms) >= 2 and (months == ms[-1]).sum() >= 50:
        inner = months != ms[-1]
        c0 = lgb.LGBMClassifier(**LGBM_CLF).fit(xa[inner], y[inner].astype(int))
        raw = c0.predict_proba(xa[~inner])[:, 1]
        iso = IsotonicRegression(out_of_bounds="clip", y_min=0.0, y_max=1.0).fit(raw, y[~inner].astype(float))
    clf = lgb.LGBMClassifier(**LGBM_CLF).fit(xa, y.astype(int))
    reg = lgb.LGBMRegressor(**LGBM_REG).fit(xa, y_net.astype(float))
    return LgbmModel(clf, reg, iso, cats)


# ── metrics ────────────────────────────────────────────────────────────────

def auc(y: np.ndarray, p: np.ndarray) -> Optional[float]:
    y = np.asarray(y, int)
    if y.min() == y.max():
        return None
    from sklearn.metrics import roc_auc_score
    return round(float(roc_auc_score(y, p)), 4)


def brier(y, p) -> float:
    return round(float(np.mean((np.asarray(p, float) - np.asarray(y, float)) ** 2)), 4)


def top_expectancy(df: pd.DataFrame, score: str, frac: float = TOP_FRAC) -> Optional[float]:
    """Mean net % of the top `frac` of rows by score, chosen WITHIN each month (as a trader would)."""
    parts = []
    for _, g in df.groupby("month"):
        n = max(1, int(math.ceil(len(g) * frac)))
        parts.append(g.nlargest(n, score)["y_net_pct"])
    return round(float(pd.concat(parts).mean()), 4) if parts else None


def calibration_table(y, p, bins: int = 10) -> pd.DataFrame:
    d = pd.DataFrame({"y": np.asarray(y, float), "p": np.asarray(p, float)})
    d["bin"] = pd.qcut(d["p"], q=min(bins, max(1, d["p"].nunique())), duplicates="drop")
    return d.groupby("bin", observed=True).agg(n=("y", "size"), predicted=("p", "mean"), observed=("y", "mean")) \
        .round(3).reset_index(drop=True)


def summarize(oos: pd.DataFrame, scores: Sequence[str]) -> pd.DataFrame:
    rows = []
    for s in scores:
        rows.append({"model": s, "oos_rows": len(oos), "auc": auc(oos["y_win"], oos[s]), "brier": brier(oos["y_win"], oos[s]),
                     "top20_expectancy_pct": top_expectancy(oos, s),
                     "all_expectancy_pct": round(float(oos["y_net_pct"].mean()), 4)})
    return pd.DataFrame(rows)


# ── walk-forward ───────────────────────────────────────────────────────────

def walk_forward(labels: pd.DataFrame, x: pd.DataFrame, min_train_months: int = 3,
                 with_lgbm: bool = True) -> pd.DataFrame:
    """OOS predictions for every month after the first `min_train_months` (expanding window)."""
    months = month_of(labels)
    ms = sorted(months.unique())
    out = []
    for i, m in enumerate(ms):
        if i < min_train_months:
            continue
        tr, te = (months < m).to_numpy(), (months == m).to_numpy()
        ytr = labels.loc[tr, "y_win"].astype(bool)
        if ytr.nunique() < 2:
            continue
        o = labels.loc[te, ["trade_id", "setup_id", "symbol", "date", "side", "strike_offset", "entry_ts_ms",
                            "y_win", "y_net_pct", "gate_htf_ok", "gate_volume_ok"]].copy()
        o["month"] = m
        o["train_rows"] = int(tr.sum())
        o["p_prior"] = float(ytr.mean())
        bm = bucket_fit(labels.loc[tr], ytr)
        o["p_bucket"] = bucket_predict(bm, labels.loc[te])
        lm = logit_fit(x.loc[tr], ytr)
        o["p_logit"] = logit_predict(lm, x.loc[te])
        if with_lgbm:
            gm = lgbm_fit(x.loc[tr], ytr, labels.loc[tr, "y_net_pct"], months[tr])
            raw, cal, net = gm.predict(x.loc[te])
            o["p_lgbm_raw"], o["p_lgbm"], o["pred_net_pct"] = raw, cal, net
            o["calibrated"] = gm.iso is not None
        out.append(o)
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def by_group(oos: pd.DataFrame, score: str, col: str) -> pd.DataFrame:
    rows = []
    for k, g in oos.groupby(col):
        rows.append({col: k, "n": len(g), "auc": auc(g["y_win"], g[score]),
                     "top20_expectancy_pct": top_expectancy(g, score),
                     "all_expectancy_pct": round(float(g["y_net_pct"].mean()), 4)})
    return pd.DataFrame(rows)


# ── explanation + persistence ─────────────────────────────────────────────

def importance(model: LgbmModel, x: pd.DataFrame, top: int = 20) -> pd.DataFrame:
    """Mean |SHAP contribution| per feature (LightGBM pred_contrib; no shap package needed)."""
    xa = align(x[FEATURES], model.cats)
    contrib = model.clf.booster_.predict(xa, pred_contrib=True)
    imp = np.abs(np.asarray(contrib)[:, :-1]).mean(axis=0)
    return (pd.DataFrame({"feature": FEATURES, "mean_abs_contribution": imp})
            .sort_values("mean_abs_contribution", ascending=False).head(top).round(5).reset_index(drop=True))


def save(model: LgbmModel, folder: Path, meta: dict) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    model.clf.booster_.save_model(str(folder / "classifier.txt"))
    model.reg.booster_.save_model(str(folder / "regressor.txt"))
    iso = None
    if model.iso is not None:
        iso = {"x": [float(v) for v in model.iso.X_thresholds_], "y": [float(v) for v in model.iso.y_thresholds_]}
    (folder / "meta.json").write_text(json.dumps({**meta, "features": FEATURES, "cat_features": CAT_FEATURES,
                                                  "categories": model.cats, "isotonic": iso}, indent=1, default=str), encoding="utf-8")
