"""
Volume-surge variants for one symbol's 1m candles (DataFrame from lab.store).

The Buy%/Sell% split and the Bullish/Bearish/Strong/Wrong-Entry rules are the
LIVE ones (app.volume_analyzer.VolumeAnalyzer); only the average volume that
the surge is measured against changes per scenario.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from . import live_code  # noqa: F401
from lab.live_code import IST
from app.volume_analyzer import VolumeAnalyzer


def add_session_columns(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    t = pd.to_datetime(df["ts_ms"], unit="ms", utc=True).dt.tz_convert(IST)
    df["session"] = t.dt.date
    # minute of the session, 0 = the 09:15 bar (ts_ms is the bar END, 09:15:59.999)
    df["minute"] = t.dt.hour * 60 + t.dt.minute - (9 * 60 + 15)
    return df


def avg_volume(df: pd.DataFrame, sc: dict) -> pd.Series:
    """Average volume to compare each bar with (NaN = not enough history)."""
    v = df["v"].astype(float)
    if sc["method"] == "rolling":
        # live: deque of the previous `window` bars (current bar excluded), spans sessions
        return v.shift(1).rolling(int(sc["window"]), min_periods=int(sc["window"])).mean()
    if sc["method"] == "tod":
        k, need = int(sc["lookback_sessions"]), int(sc["min_sessions"])
        grid = df.pivot_table(index="session", columns="minute", values="v", aggfunc="last")
        prev = grid.shift(1).rolling(k, min_periods=need).mean()  # previous sessions only
        stacked = prev.stack().rename("avg").reset_index()
        out = df[["session", "minute"]].merge(stacked, on=["session", "minute"], how="left")["avg"]
        out.index = df.index
        return out
    raise ValueError(f"unknown method {sc['method']!r}")


def classify(df: pd.DataFrame, avg: pd.Series, threshold: float) -> pd.Series:
    """Live VolumeAnalyzer signal per bar, with the scenario's avg + threshold."""
    va = VolumeAnalyzer()
    out = []
    for h, l, c, v, a in zip(df["h"], df["l"], df["c"], df["v"], avg):
        a = None if (a is None or np.isnan(a)) else float(a)
        # live rule is "surge > 2"; scale the avg so surge > threshold <=> v/avg > 2
        scaled = None if a is None else a * threshold / 2.0
        out.append(va.analyze(high=h, low=l, close=c, volume=v, avg_volume=scaled).signal)
    return pd.Series(out, index=df.index)


def forward_returns(df: pd.DataFrame, minutes: list[int]) -> pd.DataFrame:
    """Close-to-close return N bars ahead, same session only (bps)."""
    out = pd.DataFrame(index=df.index)
    c = df["c"].astype(float)
    for n in minutes:
        fut = c.groupby(df["session"]).shift(-n)
        out[f"fwd{n}"] = (fut / c - 1.0) * 1e4
    return out
