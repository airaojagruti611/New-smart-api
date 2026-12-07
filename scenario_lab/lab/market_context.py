"""
Market context for the exit-learning backtest (JOURNAL_FYERS_TEST_PLAN.md G4). Pure + small I/O helpers.

Everything is read AS OF the decision minute: a 1-minute bar (ts_ms = bar END) is usable at
time t only when ts_ms <= t, so nothing from a later minute can leak into a feature.

Market minutes (one row per minute where any stock traded), built from every stock's 1-minute
closes in data/candles/tf=1m (all ~216 Fyers stocks, not only those with options):
  ret      stock close / its previous session's last close - 1 (forward-filled within the day,
           only from bars already closed)
  n        stocks with a price so far today
  adv_pct  % of those stocks above their previous close            (market breadth)
  ew_ret_pct  equal-weight average return of those stocks, %       (index proxy: Fyers has no
           NIFTY / BANKNIFTY candles)
  sec_adv__<SECTOR>  breadth inside each sector (sectors.json of the live pipeline)

Stock volatility regime (per stock, per session): 20-session realised volatility of daily
returns computed from sessions BEFORE the decision date, ranked against the stock's own
trailing 250 sessions (>= 40 needed): < 33rd pct LOW, > 67th HIGH, else NORMAL, UNKNOWN if
there is not enough history.

entry_context() turns those + the Phase 1 setup fields into the bucket labels the exit
verdict conditions on. Continuous fields (IV, OI change, volume surge) are cut at terciles
taken from the DEVELOPMENT period only (`cuts`), never from the period being tested.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Mapping, Optional, Sequence

import numpy as np
import pandas as pd

from lab.live_code import IST, LIVE_DIR

BUCKET_FIELDS = ("side", "setup_level", "signal_strength", "strike", "dte", "time_of_day", "trend",
                 "breadth", "market_dir", "sector_breadth", "vol_regime", "iv_level", "oi_change", "volume_surge")
TERCILE_FIELDS = {"iv_level": "iv", "oi_change": "oi_chg_15m_pct", "volume_surge": "volume_surge"}
MIN_VOL_HISTORY = 40


def session_dates(ts_ms: np.ndarray) -> np.ndarray:
    """IST trading date of each bar-END timestamp (bar 09:15-09:16 ends 09:16 -> same date)."""
    return (pd.to_datetime(ts_ms - 1, unit="ms", utc=True).tz_convert(IST).date)


def load_sectors(path: Optional[Path] = None) -> Dict[str, str]:
    p = path or (LIVE_DIR / "sectors.json")
    try:
        data = json.loads(Path(p).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return {str(k).upper(): str(v).upper() for k, v in data.items() if not str(k).startswith("_")}


def stock_returns(df: pd.DataFrame) -> pd.DataFrame:
    """One stock's minutes -> ts_ms, date, ret (vs the previous session's last close)."""
    if df is None or df.empty:
        return pd.DataFrame(columns=["ts_ms", "date", "ret"])
    d = df[["ts_ms", "c"]].sort_values("ts_ms").drop_duplicates("ts_ms", keep="last").copy()
    d["date"] = session_dates(d["ts_ms"].to_numpy(np.int64))
    last = d.groupby("date")["c"].last()
    prev = last.shift(1)
    d["ret"] = d["c"] / d["date"].map(prev) - 1.0
    return d[["ts_ms", "date", "ret"]].dropna(subset=["ret"]).reset_index(drop=True)


def market_minutes(returns: Mapping[str, pd.DataFrame], sectors: Mapping[str, str]) -> pd.DataFrame:
    """Cross-stock breadth per minute. A stock counts from its first bar of the day; its last known
    return is carried forward within that day only (never into the next session)."""
    frames = [r.assign(symbol=s) for s, r in returns.items() if r is not None and not r.empty]
    if not frames:
        return pd.DataFrame(columns=["ts_ms", "n", "adv_pct", "ew_ret_pct"])
    long = pd.concat(frames, ignore_index=True)
    out = []
    for day, g in long.groupby("date", sort=True):
        wide = g.pivot_table(index="ts_ms", columns="symbol", values="ret", aggfunc="last").sort_index().ffill()
        n = wide.notna().sum(axis=1)
        row = pd.DataFrame({"ts_ms": wide.index.to_numpy(np.int64), "n": n.to_numpy(),
                            "adv_pct": ((wide > 0).sum(axis=1) / n.replace(0, np.nan) * 100.0).to_numpy(),
                            "ew_ret_pct": (wide.mean(axis=1) * 100.0).to_numpy()})
        by_sec: Dict[str, List[str]] = {}
        for s in wide.columns:
            if sectors.get(s):
                by_sec.setdefault(sectors[s], []).append(s)
        for sec, cols in by_sec.items():
            w = wide[cols]
            k = w.notna().sum(axis=1).replace(0, np.nan)
            row[f"sec_adv__{sec}"] = ((w > 0).sum(axis=1) / k * 100.0).to_numpy()
        out.append(row)
    res = pd.concat(out, ignore_index=True).sort_values("ts_ms").reset_index(drop=True)
    return res


def vol_regimes(df: pd.DataFrame, window: int = 20, lookback: int = 250) -> pd.DataFrame:
    """One stock: date -> rv20 known at the open of that date (sessions BEFORE it) + LOW/NORMAL/HIGH."""
    if df is None or df.empty:
        return pd.DataFrame(columns=["date", "rv20", "vol_pct", "vol_regime"])
    d = df[["ts_ms", "c"]].sort_values("ts_ms")
    closes = d.groupby(session_dates(d["ts_ms"].to_numpy(np.int64)))["c"].last()
    lr = np.log(closes).diff()
    rv = lr.rolling(window, min_periods=window).std().shift(1)        # up to the PREVIOUS session
    pct = rv.rolling(lookback, min_periods=MIN_VOL_HISTORY).apply(
        lambda x: (x[:-1] < x[-1]).mean() * 100.0 if np.isfinite(x[-1]) else np.nan, raw=True)
    reg = np.where(pct.isna(), "UNKNOWN", np.where(pct < 33.3, "LOW", np.where(pct > 66.7, "HIGH", "NORMAL")))
    return pd.DataFrame({"date": closes.index, "rv20": rv.to_numpy(), "vol_pct": pct.to_numpy(), "vol_regime": reg})


def build(symbols: Iterable[str], loader: Callable[[str], pd.DataFrame], sectors: Mapping[str, str]):
    """(market minutes, per-stock vol regimes) from every stock the loader can give."""
    rets, vols = {}, []
    for s in symbols:
        df = loader(s)
        rets[s] = stock_returns(df)
        v = vol_regimes(df)
        if not v.empty:
            vols.append(v.assign(symbol=s))
    vol = pd.concat(vols, ignore_index=True) if vols else pd.DataFrame(columns=["date", "rv20", "vol_pct",
                                                                                 "vol_regime", "symbol"])
    return market_minutes(rets, sectors), vol


# ── per-entry context ─────────────────────────────────────────────────

def _aligned(value: pd.Series, side: pd.Series) -> pd.Series:
    """Positive = in the trade's direction (CE wants up, PE wants down)."""
    return np.where(side.astype(str).str.upper() == "PE", -value, value)


def _three(x: pd.Series, lo: float, hi: float, names=("AGAINST", "MIXED", "WITH")) -> pd.Series:
    out = np.where(x.isna(), "UNKNOWN", np.where(x < lo, names[0], np.where(x > hi, names[2], names[1])))
    return pd.Series(out, index=x.index)


def attach_market(entries: pd.DataFrame, minutes: pd.DataFrame, vol: pd.DataFrame,
                  sectors: Mapping[str, str]) -> pd.DataFrame:
    """Add adv_pct / ew_ret_pct / sector_adv_pct (last minute CLOSED at or before the decision,
    same session) and the stock's vol regime of that date."""
    e = entries.copy()
    e["_ord"] = np.arange(len(e))
    if minutes is not None and not minutes.empty:
        m = minutes.sort_values("ts_ms")
        e = e.sort_values("decision_ts_ms")
        j = pd.merge_asof(e[["_ord", "decision_ts_ms"]].astype({"decision_ts_ms": np.int64}),
                          m.rename(columns={"ts_ms": "mkt_ts_ms"}).astype({"mkt_ts_ms": np.int64}),
                          left_on="decision_ts_ms", right_on="mkt_ts_ms", direction="backward")
        same_day = session_dates(j["mkt_ts_ms"].fillna(0).to_numpy(np.int64)) == \
            session_dates(j["decision_ts_ms"].to_numpy(np.int64))
        j.loc[~same_day, [c for c in j.columns if c not in ("_ord", "decision_ts_ms")]] = np.nan
        sec_cols = {c[len("sec_adv__"):]: c for c in j.columns if c.startswith("sec_adv__")}
        sym = e.set_index("_ord")["symbol"].reindex(j["_ord"]).to_numpy()
        j["sector_adv_pct"] = [j.at[i, sec_cols[sectors[s]]] if sectors.get(str(s).upper()) in sec_cols else np.nan
                               for i, s in zip(j.index, [str(x).upper() for x in sym])]
        e = e.merge(j[["_ord", "mkt_ts_ms", "n", "adv_pct", "ew_ret_pct", "sector_adv_pct"]]
                    .rename(columns={"n": "mkt_n"}), on="_ord", how="left")
    else:
        for c in ("mkt_ts_ms", "mkt_n", "adv_pct", "ew_ret_pct", "sector_adv_pct"):
            e[c] = np.nan
    if vol is not None and not vol.empty:
        v = vol.assign(date=pd.to_datetime(vol["date"]).dt.date)[["symbol", "date", "vol_regime", "vol_pct"]]
        e = e.assign(_d=pd.to_datetime(e["date"]).dt.date).merge(
            v.rename(columns={"date": "_d"}), on=["symbol", "_d"], how="left").drop(columns="_d")
    else:
        e["vol_regime"], e["vol_pct"] = "UNKNOWN", np.nan
    return e.sort_values("_ord").drop(columns="_ord").reset_index(drop=True)


def tercile_cuts(dev: pd.DataFrame) -> Dict[str, List[float]]:
    """33rd / 67th percentiles of the continuous fields, from the development period only."""
    out = {}
    for name, col in TERCILE_FIELDS.items():
        x = pd.to_numeric(dev.get(col), errors="coerce").dropna() if col in dev else pd.Series(dtype=float)
        if len(x) >= 30:
            out[name] = [float(x.quantile(1 / 3)), float(x.quantile(2 / 3))]
    return out


def entry_context(e: pd.DataFrame, cuts: Mapping[str, Sequence[float]]) -> pd.DataFrame:
    """Bucket label per entry for every BUCKET_FIELDS name (string, 'UNKNOWN' when missing)."""
    side = e["side"].astype(str).str.upper()
    out = pd.DataFrame(index=e.index)
    out["side"] = side
    out["setup_level"] = e.get("level", pd.Series("UNKNOWN", index=e.index)).fillna("UNKNOWN").astype(str).str.upper()
    out["signal_strength"] = e.get("signal_strength", pd.Series("UNKNOWN", index=e.index)).fillna("UNKNOWN") \
        .astype(str).str.upper()
    off = pd.to_numeric(e["strike_offset"], errors="coerce")
    out["strike"] = np.where(off == 0, "ATM", np.where(off > 0, "OTM", "ITM"))
    dte = pd.to_numeric(e.get("dte"), errors="coerce")
    out["dte"] = np.where(dte.isna(), "UNKNOWN", np.where(dte <= 3, "0-3", np.where(dte <= 10, "4-10", "11+")))
    mod = pd.to_numeric(e.get("minute_of_day"), errors="coerce")          # minutes after 09:15
    out["time_of_day"] = np.where(mod.isna(), "UNKNOWN", np.where(mod < 60, "OPEN", np.where(mod >= 255, "LATE", "MID")))
    want = np.where(side == "PE", "bearish", "bullish")
    votes = sum((e[c].astype(str).str.lower() == want).astype(int) for c in ("st_30m", "st_10m", "st_5m", "st_1m")
                if c in e)
    out["trend"] = np.where(votes >= 4, "STRONG", np.where(votes == 3, "MODERATE", "WEAK"))
    adv = pd.to_numeric(e.get("adv_pct"), errors="coerce")
    out["breadth"] = _three(pd.Series(_aligned(adv - 50.0, side), index=e.index), -10.0, 10.0)
    ew = pd.to_numeric(e.get("ew_ret_pct"), errors="coerce")
    out["market_dir"] = _three(pd.Series(_aligned(ew, side), index=e.index), -0.2, 0.2)
    sec = pd.to_numeric(e.get("sector_adv_pct"), errors="coerce")
    out["sector_breadth"] = _three(pd.Series(_aligned(sec - 50.0, side), index=e.index), -20.0, 20.0)
    out["vol_regime"] = e.get("vol_regime", pd.Series("UNKNOWN", index=e.index)).fillna("UNKNOWN").astype(str)
    for name, col in TERCILE_FIELDS.items():
        x = pd.to_numeric(e.get(col), errors="coerce")
        if name in cuts:
            lo, hi = cuts[name]
            out[name] = np.where(x.isna(), "UNKNOWN", np.where(x <= lo, "LOW", np.where(x > hi, "HIGH", "MID")))
        else:
            out[name] = "UNKNOWN"
    return out.astype(str)
