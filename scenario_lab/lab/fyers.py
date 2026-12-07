"""
Fyers historical parquet -> lab store (AI plan Phase 1, steps 1.2 / 1.3). Pure pandas, no I/O
except the explicit read/write helpers at the bottom.

Raw layout (Drive folder "fyers", downloaded by download_fyers.py):
  raw/fyers/eq_1d/SYM.parquet
  raw/fyers/eq_1m/YYYY-MM/SYM.parquet
  raw/fyers/fut_1m/<expiry>/SYM.parquet
  raw/fyers/opt_1m/<expiry>/SYM.parquet          every strike, CE + PE, near-month window

Raw columns: ts (epoch s, bar START), time_ist, open high low close volume, symbol
  + fut/opt: open_interest, underlying;  opt: implied_volatility (%), delta gamma theta vega,
  strike, cp (CE/PE), expiry (YYYY-MM-DD)

Lab conventions (same as live, app/candle_builder.py):
  1m ts_ms = bar END = start + 59_999 ms; session bars 09:15 <= start < 15:30 IST only
  1d ts_ms = 15:29:59.999 IST of the session date
  Fyers forward-fills untraded option minutes (volume 0, OHLC = last close): kept, but
  traded = False so a backtest never "fills" on a bar where nothing traded.
"""

from __future__ import annotations

import datetime as dt
import os
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np
import pandas as pd

from .live_code import DATA_DIR

from app.candle_builder import session_close_bar_ts_ms
from lab.live_code import IST

# Where the downloaded Drive folder "fyers" lives (eq_1d/, eq_1m/, fut_1m/, opt_1m/ inside).
# Point FYERS_RAW_DIR at e.g. a Google Drive for Desktop sync folder to skip rclone entirely.
RAW_DIR = Path(os.getenv("FYERS_RAW_DIR") or DATA_DIR / "raw" / "fyers")
BAR_END_MS = 59_999
SESSION_START_MIN = 9 * 60 + 15
SESSION_END_MIN = 15 * 60 + 30              # exclusive (last bar starts 15:29)

EQ_COLS = ["ts_ms", "o", "h", "l", "c", "v"]
FUT_COLS = EQ_COLS + ["oi"]
OPT_COLS = ["ts_ms", "contract", "strike", "cp", "o", "h", "l", "c", "v", "oi",
            "iv", "delta", "gamma", "theta", "vega", "traded"]

# a raw option file below these is a stub (e.g. 1 contract, 1 day) and is skipped
STUB_MIN_CONTRACTS = 4
STUB_MIN_DAYS = 2


# ── helpers ────────────────────────────────────────────────────────────────

def _ist_minutes(ts_s: pd.Series) -> pd.Series:
    t = pd.to_datetime(ts_s, unit="s", utc=True).dt.tz_convert(IST)
    return t.dt.hour * 60 + t.dt.minute


def session_mask(ts_s: pd.Series) -> pd.Series:
    """Bar START inside the regular session (09:15 <= start < 15:30 IST)."""
    m = _ist_minutes(ts_s)
    return (m >= SESSION_START_MIN) & (m < SESSION_END_MIN)


def ohlc_bad(df: pd.DataFrame) -> pd.Series:
    lo = df[["open", "close"]].min(axis=1)
    hi = df[["open", "close"]].max(axis=1)
    nonpos = (df[["open", "high", "low", "close"]] <= 0).any(axis=1)
    return (df["low"] > lo + 1e-9) | (df["high"] < hi - 1e-9) | nonpos | df[["open", "high", "low", "close"]].isna().any(axis=1)


def _base(df: pd.DataFrame, key: List[str]) -> tuple[pd.DataFrame, Dict[str, int]]:
    stats = {"rows_in": int(len(df))}
    df = df[session_mask(df["ts"])]
    stats["outside_session"] = stats["rows_in"] - int(len(df))
    bad = ohlc_bad(df)
    stats["bad_ohlc"] = int(bad.sum())
    df = df[~bad]
    n = len(df)
    df = df.sort_values("ts").drop_duplicates(key, keep="last")
    stats["duplicates"] = n - int(len(df))
    return df, stats


# ── curation (pure) ────────────────────────────────────────────────────────

def curate_eq_1m(raw: pd.DataFrame) -> tuple[pd.DataFrame, Dict[str, int]]:
    df, stats = _base(raw, ["ts"])
    out = pd.DataFrame({
        "ts_ms": df["ts"].astype("int64") * 1000 + BAR_END_MS,
        "o": df["open"], "h": df["high"], "l": df["low"], "c": df["close"],
        "v": df["volume"].fillna(0.0),
    })
    stats["rows_out"] = int(len(out))
    return out[EQ_COLS].reset_index(drop=True), stats


def curate_eq_1d(raw: pd.DataFrame) -> tuple[pd.DataFrame, Dict[str, int]]:
    """Daily bars: Fyers stamps 00:00 UTC (05:30 IST) of the date -> canonical 15:29:59.999 IST."""
    df = raw.copy()
    stats = {"rows_in": int(len(df))}
    bad = ohlc_bad(df)
    stats["bad_ohlc"] = int(bad.sum())
    df = df[~bad]
    days = pd.to_datetime(df["ts"], unit="s", utc=True).dt.tz_convert(IST).dt.date
    out = pd.DataFrame({
        "ts_ms": [session_close_bar_ts_ms(d) for d in days],
        "o": df["open"].values, "h": df["high"].values, "l": df["low"].values,
        "c": df["close"].values, "v": df["volume"].fillna(0.0).values,
    })
    n = len(out)
    out = out.drop_duplicates("ts_ms", keep="last").sort_values("ts_ms").reset_index(drop=True)
    stats["duplicates"] = n - int(len(out))
    stats["rows_out"] = int(len(out))
    return out[EQ_COLS], stats


def curate_fut_1m(raw: pd.DataFrame) -> tuple[pd.DataFrame, Dict[str, int]]:
    eq, stats = curate_eq_1m(raw)
    df, _ = _base(raw, ["ts"])
    eq["oi"] = df["open_interest"].values
    return eq[FUT_COLS], stats


def is_stub(raw: pd.DataFrame) -> bool:
    if raw.empty:
        return True
    days = pd.to_datetime(raw["ts"], unit="s", utc=True).dt.tz_convert(IST).dt.date.nunique()
    return raw["symbol"].nunique() < STUB_MIN_CONTRACTS or days < STUB_MIN_DAYS


def curate_opt_1m(raw: pd.DataFrame) -> tuple[pd.DataFrame, Dict[str, int]]:
    df, stats = _base(raw, ["symbol", "ts"])
    cp = df["cp"].astype(str).str.upper()
    keep = cp.isin(["CE", "PE"]) & df["strike"].gt(0)
    stats["bad_contract"] = int((~keep).sum())
    df, cp = df[keep], cp[keep]
    iv = df["implied_volatility"].where(df["implied_volatility"].between(0.0, 500.0, inclusive="neither"))
    stats["bad_iv"] = int(iv.isna().sum() - df["implied_volatility"].isna().sum())
    out = pd.DataFrame({
        "ts_ms": df["ts"].astype("int64") * 1000 + BAR_END_MS,
        "contract": df["symbol"].astype(str).str.replace("NSE:", "", regex=False),
        "strike": df["strike"].astype(float),
        "cp": cp,
        "o": df["open"], "h": df["high"], "l": df["low"], "c": df["close"],
        "v": df["volume"].fillna(0.0),
        "oi": df["open_interest"],
        "iv": iv,
        "delta": df["delta"], "gamma": df["gamma"], "theta": df["theta"], "vega": df["vega"],
    })
    out["traded"] = out["v"] > 0
    stats["rows_out"] = int(len(out))
    stats["filled_bars"] = int((~out["traded"]).sum())
    return out[OPT_COLS].sort_values(["contract", "ts_ms"]).reset_index(drop=True), stats


# ── quality (pure) ─────────────────────────────────────────────────────────

def _day(ts_ms: pd.Series) -> pd.Series:
    return pd.to_datetime(ts_ms, unit="ms", utc=True).dt.tz_convert(IST).dt.date


def eq_quality(df: pd.DataFrame) -> Dict[str, object]:
    if df.empty:
        return {"days": 0}
    per_day = df.groupby(_day(df["ts_ms"])).size()
    return {"days": int(len(per_day)), "full_days": int((per_day == 375).sum()),
            "short_days": int((per_day < 375).sum()), "min_bars": int(per_day.min()),
            "zero_volume_pct": round(float((df["v"] == 0).mean() * 100), 2)}


def atm_coverage(opt: pd.DataFrame, spot_1m: Optional[pd.DataFrame], width: int = 3) -> Optional[float]:
    """
    % of (day) where every strike within +/-`width` steps of the day's ATM (from the underlying's
    first close of the day) exists for BOTH CE and PE with >= 1 traded bar. None without spot.
    """
    if spot_1m is None or spot_1m.empty or opt.empty:
        return None
    strikes = np.sort(opt["strike"].unique())
    if len(strikes) < 2:
        return 0.0
    step = float(np.median(np.diff(strikes)))
    o = opt[opt["traded"]].assign(day=_day(opt.loc[opt["traded"], "ts_ms"]))
    s = spot_1m.assign(day=_day(spot_1m["ts_ms"])).groupby("day")["c"].first()
    days = sorted(set(_day(opt["ts_ms"])))
    ok = 0
    for d in days:
        if d not in s.index:
            continue
        atm = round(s[d] / step) * step
        want = {round(atm + k * step, 4) for k in range(-width, width + 1)}
        got = o[o["day"] == d]
        have = {cp: set(np.round(got.loc[got["cp"] == cp, "strike"].unique(), 4)) for cp in ("CE", "PE")}
        if want <= have["CE"] and want <= have["PE"]:
            ok += 1
    n = sum(1 for d in days if d in s.index)
    return round(100.0 * ok / n, 1) if n else None


def opt_quality(opt: pd.DataFrame, spot_1m: Optional[pd.DataFrame] = None) -> Dict[str, object]:
    if opt.empty:
        return {"days": 0}
    has = opt["delta"].notna()
    bad_delta = (has & (((opt["cp"] == "CE") & ~opt["delta"].between(0, 1)) |
                        ((opt["cp"] == "PE") & ~opt["delta"].between(-1, 0)))).sum()
    return {"days": int(_day(opt["ts_ms"]).nunique()), "contracts": int(opt["contract"].nunique()),
            "strikes": int(opt["strike"].nunique()),
            "traded_pct": round(float(opt["traded"].mean() * 100), 1),
            "iv_missing_pct": round(float(opt["iv"].isna().mean() * 100), 1),
            "greeks_missing_pct": round(float((~has).mean() * 100), 1),
            "bad_delta": int(bad_delta),
            "atm3_coverage_pct": atm_coverage(opt, spot_1m)}


# ── I/O ────────────────────────────────────────────────────────────────────

def opt_path(symbol: str, expiry: str) -> Path:
    return DATA_DIR / "options" / "tf=1m" / f"symbol={symbol.upper()}" / f"expiry={expiry}.parquet"


def fut_path(symbol: str, expiry: str) -> Path:
    return DATA_DIR / "futures" / "tf=1m" / f"symbol={symbol.upper()}" / f"expiry={expiry}.parquet"


def write_parquet(path: Path, df: pd.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    df.to_parquet(tmp, index=False)
    tmp.replace(path)


def month_of(ts_ms: pd.Series) -> pd.Series:
    return pd.to_datetime(ts_ms, unit="ms", utc=True).dt.tz_convert(IST).dt.strftime("%Y-%m")


def merge_keep_existing(existing: pd.DataFrame, new: pd.DataFrame) -> pd.DataFrame:
    """Existing lab bars (Angel history / live archive) win; Fyers fills only missing timestamps."""
    if existing is None or existing.empty:
        return new.sort_values("ts_ms").reset_index(drop=True)
    add = new[~new["ts_ms"].isin(existing["ts_ms"])]
    return pd.concat([existing, add], ignore_index=True).sort_values("ts_ms").reset_index(drop=True)

