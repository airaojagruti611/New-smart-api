"""
app/market_vol.py
─────────────────
Market-wide volatility regime for workers that only need the label (Slippage Estimator buckets,
Order Executor slippage gate, Trade Ranking slippage). Same keys and severity rule as ICARE
(run_icare.market_vol + app/risk_management.classify_vol_regime): the most severe of the fresh
md:vol:regime:latest label and India VIX (md:vix:latest). "" when nothing fresh is known.
"""

from __future__ import annotations

import json
import math
import os
from typing import Optional

from app.risk_management import classify_vol_regime

VOL_REGIME_KEY = os.getenv("RISK_VOL_REGIME_KEY", "md:vol:regime:latest")
VIX_KEY = os.getenv("RISK_VIX_KEY", "md:vix:latest")
MAX_AGE_MS = int(float(os.getenv("RISK_MARKET_VOL_MAX_AGE_SEC", "900")) * 1000)


def _num(v) -> Optional[float]:
    try:
        x = float(v)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def fresh_doc(raw, now_ms: int, max_age_ms: int = MAX_AGE_MS) -> Optional[dict]:
    if raw in (None, ""):
        return None
    try:
        doc = json.loads(raw) if isinstance(raw, str) else raw
    except Exception:
        return None
    if not isinstance(doc, dict):
        return None
    ts = int(_num(doc.get("ts_ms")) or 0)
    if ts <= 0 or (max_age_ms > 0 and now_ms - ts > max_age_ms):
        return None
    return doc


def vol_regime_from_docs(regime_doc: Optional[dict], vix_doc: Optional[dict]) -> str:
    label, vix = None, None
    if regime_doc:
        label = regime_doc.get("regime") or regime_doc.get("vol_regime")
        vix = _num(regime_doc.get("vix"))
    if vix is None and vix_doc:
        vix = _num(vix_doc.get("vix")) or _num(vix_doc.get("ltp")) or _num(vix_doc.get("value"))
    regime, _src = classify_vol_regime(label, vix)
    return "" if regime == "UNKNOWN" else regime


def load_vol_regime(r, now_ms: int, max_age_ms: int = MAX_AGE_MS) -> str:
    """LOW / NORMAL / HIGH / EXTREME from fresh market keys, '' when unknown (never raises)."""
    try:
        return vol_regime_from_docs(fresh_doc(r.get(VOL_REGIME_KEY), now_ms, max_age_ms),
                                    fresh_doc(r.get(VIX_KEY), now_ms, max_age_ms))
    except Exception:
        return ""
