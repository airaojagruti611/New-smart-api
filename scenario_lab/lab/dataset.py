"""Load Phase 2 labels + build the shared feature matrix (used by Phases 3, 4 and the backtest)."""

from __future__ import annotations

import json
from typing import Tuple

import pandas as pd

from . import live_code, store
from .features import atr14_pct_by_date, build, month_of

LABELS = live_code.DATA_DIR / "labels" / "labels.parquet"
MODELS = live_code.DATA_DIR / "models"


def load() -> Tuple[pd.DataFrame, pd.DataFrame, dict]:
    if not LABELS.exists():
        raise SystemExit("no data/labels/labels.parquet: run phase2_labels.py first")
    labels = pd.read_parquet(LABELS).sort_values("entry_ts_ms").reset_index(drop=True)
    atr = {s: atr14_pct_by_date(store.load("1d", s)) for s in labels["symbol"].unique()}
    x = build(labels, atr_lookup=atr)
    meta = json.loads((LABELS.parent / "labels_meta.json").read_text(encoding="utf-8"))
    labels["month"] = month_of(labels)
    return labels, x, meta
