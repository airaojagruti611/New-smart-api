"""
Model features (Phases 3-5 and the live scorer share this one definition).

ONE pooled model across all stocks (AI_LEARNING_AGENT_PLAN.md §4): the stock's character
enters as features (sector, ATR %, premium %, lot value), never as a separate model.
Every feature is known at the decision bar close (Phase 1 guarantees it for setup columns;
atr14_pct here uses daily bars strictly BEFORE the session).
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np
import pandas as pd

CAT_FEATURES: List[str] = [
    "side", "level", "signal_strength", "st_bias", "st_30m", "st_10m", "st_5m", "st_1m", "ema_state",
    "htf_bias", "htf_daily", "htf_weekly", "htf_monthly", "volume_signal", "sector",
]
NUM_FEATURES: List[str] = [
    "minute_of_day", "weekday", "dist_P_pct", "volume_surge", "day_range_pct_so_far", "dte", "strike_offset",
    "moneyness_pct", "iv", "abs_delta", "gamma", "theta_pct", "vega_pct", "oi_chg_15m_pct", "log_opt_vol_15m",
    "traded_share_15m", "opt_age_min", "gate_htf_ok", "gate_volume_ok", "premium_pct", "atr14_pct",
    "log_lot_value",
]
FEATURES = CAT_FEATURES + NUM_FEATURES

SECTORS_FILE = Path(__file__).resolve().parents[2] / "angel_md_redis" / "sectors.json"


def load_sectors() -> Dict[str, str]:
    try:
        d = json.loads(SECTORS_FILE.read_text(encoding="utf-8"))
        return {k.upper(): str(v) for k, v in d.items() if not k.startswith("_")}
    except Exception:
        return {}


def atr14_pct_by_date(daily: pd.DataFrame, period: int = 14) -> Dict[str, float]:
    """date (ISO) -> ATR(period) % of close, from daily bars BEFORE that date (no look-ahead)."""
    if daily is None or daily.empty:
        return {}
    d = daily.sort_values("ts_ms").reset_index(drop=True)
    prev_c = d["c"].shift(1)
    tr = pd.concat([d["h"] - d["l"], (d["h"] - prev_c).abs(), (d["l"] - prev_c).abs()], axis=1).max(axis=1)
    atr = tr.rolling(period, min_periods=period).mean() / d["c"] * 100.0
    dates = pd.to_datetime(d["ts_ms"], unit="ms", utc=True).dt.tz_convert("Asia/Kolkata").dt.date
    out: Dict[str, float] = {}
    # the value computed on day i is known after day i closes -> it applies to day i+1
    for i in range(len(d) - 1):
        if pd.notna(atr.iloc[i]):
            out[dates.iloc[i + 1].isoformat()] = float(atr.iloc[i])
    if len(d) and pd.notna(atr.iloc[-1]):
        out[(dates.iloc[-1] + dt.timedelta(days=1)).isoformat()] = float(atr.iloc[-1])
    return out


def _col(df: pd.DataFrame, name: str) -> pd.Series:
    """Column as numbers; a missing column is all-NaN (the models handle missing values)."""
    if name not in df.columns:
        return pd.Series(np.nan, index=df.index, dtype=float)
    return pd.to_numeric(df[name], errors="coerce").astype(float)


def build(df: pd.DataFrame, sectors: Optional[Dict[str, str]] = None,
          atr_lookup: Optional[Dict[str, Dict[str, float]]] = None) -> pd.DataFrame:
    """Setup / label rows -> model matrix (FEATURES columns; categories as pandas 'category')."""
    sectors = load_sectors() if sectors is None else sectors
    x = pd.DataFrame(index=df.index)
    for c in CAT_FEATURES:
        if c == "sector":
            x[c] = df["symbol"].astype(str).str.upper().map(lambda s: sectors.get(s, "UNKNOWN"))
        else:
            x[c] = df[c].fillna("").astype(str) if c in df.columns else ""
    opt_last = _col(df, "opt_last")
    px = _col(df, "entry_price_raw") if "entry_price_raw" in df.columns else _col(df, "opt_last")
    spot = _col(df, "spot")
    for c in ("minute_of_day", "weekday", "dist_P_pct", "volume_surge", "day_range_pct_so_far", "dte",
              "strike_offset", "moneyness_pct", "iv", "gamma", "oi_chg_15m_pct", "traded_share_15m", "opt_age_min"):
        x[c] = _col(df, c)
    x["abs_delta"] = _col(df, "delta").abs()
    x["theta_pct"] = (_col(df, "theta").abs() / opt_last * 100.0).where(opt_last > 0)
    x["vega_pct"] = (_col(df, "vega") / opt_last * 100.0).where(opt_last > 0)
    x["log_opt_vol_15m"] = np.log1p(_col(df, "opt_vol_15m").clip(lower=0))
    for c in ("gate_htf_ok", "gate_volume_ok"):
        x[c] = df[c].fillna(False).astype(float) if c in df.columns else 0.0
    x["premium_pct"] = (px / spot * 100.0).where(spot > 0)
    if atr_lookup:
        x["atr14_pct"] = [atr_lookup.get(s, {}).get(d) for s, d in zip(df["symbol"], df["date"])]
        x["atr14_pct"] = pd.to_numeric(x["atr14_pct"], errors="coerce").astype(float)
    else:
        x["atr14_pct"] = _col(df, "atr14_pct")
    lot = _col(df, "lot_size")
    x["log_lot_value"] = np.log1p((px * lot).clip(lower=0))
    for c in CAT_FEATURES:
        x[c] = x[c].astype("category")
    return x[FEATURES]


def month_of(df: pd.DataFrame) -> pd.Series:
    return df["date"].astype(str).str[:7]
