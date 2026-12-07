"""
Load a saved Phase 4 model and score setups — the contract the live pipeline will use in
Phase 5 (shadow scoring). Needs only lightgbm + pandas; no sklearn at scoring time.

    scorer = AIScorer.load("data/models/ai_20261207_1319_964380")
    out = scorer.score(rows)            # rows: DataFrame with the Phase 1 setup columns
    # -> p_win (calibrated), pred_net_pct, model_version, top_reasons (feature contributions)

    best = scorer.pick_strike(rows_for_one_setup)   # the offset with the best predicted net %

drift_status() is the Phase 6 monitor: compare recent REAL outcomes with what the model
predicted for them; when the gap is large on enough trades the model's confidence is cut or
it is disabled (it can only ever reduce trading, never raise risk).
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np
import pandas as pd

from .features import CAT_FEATURES, FEATURES, build


class AIScorer:
    def __init__(self, folder: Path):
        import lightgbm as lgb
        self.folder = Path(folder)
        self.meta = json.loads((self.folder / "meta.json").read_text(encoding="utf-8"))
        if self.meta.get("features") != FEATURES:
            raise ValueError("model features differ from lab/features.py: retrain or use matching code")
        self.clf = lgb.Booster(model_file=str(self.folder / "classifier.txt"))
        self.reg = lgb.Booster(model_file=str(self.folder / "regressor.txt"))
        self.cats: Dict[str, List[str]] = self.meta["categories"]
        iso = self.meta.get("isotonic")
        self.iso = (np.asarray(iso["x"], float), np.asarray(iso["y"], float)) if iso else None
        self.version = self.meta["model_version"]

    @classmethod
    def load(cls, folder) -> "AIScorer":
        return cls(Path(folder))

    @classmethod
    def latest(cls, models_dir) -> "AIScorer":
        name = (Path(models_dir) / "LATEST").read_text(encoding="utf-8").strip()
        return cls(Path(models_dir) / name)

    def _matrix(self, rows: pd.DataFrame, atr_lookup=None) -> pd.DataFrame:
        x = build(rows, atr_lookup=atr_lookup)
        for c in CAT_FEATURES:
            x[c] = pd.Categorical(x[c].astype(str), categories=self.cats[c])
        return x

    def calibrate(self, raw: np.ndarray) -> np.ndarray:
        if self.iso is None:
            return raw
        return np.interp(raw, self.iso[0], self.iso[1])

    def score(self, rows: pd.DataFrame, atr_lookup=None, top_reasons: int = 3) -> pd.DataFrame:
        x = self._matrix(rows, atr_lookup)
        raw = self.clf.predict(x)
        contrib = self.clf.predict(x, pred_contrib=True)[:, :-1]
        reasons = []
        for row in contrib:
            idx = np.argsort(-np.abs(row))[:top_reasons]
            reasons.append([f"{FEATURES[i]}{'+' if row[i] > 0 else '-'}" for i in idx])
        out = pd.DataFrame({"p_win_raw": raw, "p_win": self.calibrate(raw), "pred_net_pct": self.reg.predict(x),
                            "top_reasons": reasons}, index=rows.index)
        out["model_version"] = self.version
        return out

    def pick_strike(self, rows: pd.DataFrame, atr_lookup=None) -> Optional[pd.Series]:
        """Among one setup's strike offsets: the row with the highest predicted net %."""
        if rows.empty:
            return None
        s = self.score(rows, atr_lookup)
        i = s["pred_net_pct"].idxmax()
        return pd.concat([rows.loc[i], s.loc[i]])


def drift_status(p_pred: List[float], y_real: List[int], min_n: int = 50, warn_gap: float = 0.08,
                 disable_gap: float = 0.15) -> dict:
    """
    Calibration drift on recent live / paper trades. gap = mean(predicted) - observed win rate.
      n < min_n                  -> INSUFFICIENT (no action)
      gap > disable_gap          -> DISABLE      (confidence_multiplier 0: model off)
      gap > warn_gap             -> REDUCE       (confidence_multiplier 0.5)
      else                       -> OK
    Only over-confidence acts: a model that is too pessimistic just trades less.
    """
    n = len(p_pred)
    if n < min_n:
        return {"status": "INSUFFICIENT", "n": n, "confidence_multiplier": 1.0}
    gap = float(np.mean(p_pred)) - float(np.mean(y_real))
    se = math.sqrt(max(np.mean(y_real) * (1 - np.mean(y_real)), 1e-9) / n)
    if gap > disable_gap and gap > 2 * se:
        status, mult = "DISABLE", 0.0
    elif gap > warn_gap and gap > 2 * se:
        status, mult = "REDUCE", 0.5
    else:
        status, mult = "OK", 1.0
    return {"status": status, "n": n, "gap": round(gap, 4), "se": round(se, 4), "confidence_multiplier": mult}
