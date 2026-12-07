"""
Historical replay -> labelled-setup raw material (AI plan Phase 1, steps 1.4-1.6).

For every 1-minute bar of the underlying it rebuilds, with the LIVE code in angel_md_redis/app,
what the algo knew at that bar's close:

  Supertrend(7, 1) on 30m / 10m / 5m / 1m, 3-of-4 majority  (run_supertrend_mtf_bias)
  EMA 9/26 state on 1m                                       (run_ema_cross)
  classic pivot break on 1m (prev-day H/L/C)                 (run_level_entry)
  HTF daily/weekly bias, monthly veto 3 %  (dw_veto)        (run_htf_trend_filter)
  1m volume signal, 20-bar average                           (run_volume_analyzer)
  -> entry_trigger._module1_decision (ST + EMA + pivot)      (app/entry_trigger.py)

A SETUP is every bar where Module 1 fires (BUY CALL / BUY PUT). The live confirmation gates
are RECORDED as features, not required (gate_htf_ok, gate_volume_ok; OI positioning, Greeks
MARKUP and breadth need data Fyers 1m does not carry and are left blank) so the AI can learn
which gates actually matter.

For each setup, contracts ATM-2 .. ATM+2 on the trade side of the nearest expiry are looked up:
  entry  = OPEN of the first TRADED option bar that starts after the decision bar closes,
           within ENTRY_MAX_WAIT_MIN; never a forward-filled bar. No traded bar -> no entry.
  cost   = half-spread model (HALF_SPREAD_PCT of premium, min one tick) stored SEPARATELY
           from the raw price, so Phase 2 can change the cost model without re-running this.
  path   = every option minute from entry to the session close (c / h / l / traded / iv /
           delta) for exit-rule replay and labelling in Phase 2.

No look-ahead: every feature uses bars with ts_ms <= decision ts_ms (bar END); higher
timeframes use only CLOSED buckets; pivots / HTF use only days before the session.
Known differences from live (documented, not hidden):
  * indicators run on the full history instead of live's rolling window (ST 200 bars,
    EMA 250): Wilder ATR / EMA converge, so values differ only in the first bars;
  * no bid/ask, depth or tick data -> SIE liquidity / execution scores are not reproduced;
    option volume, OI and traded-bar share are recorded as liquidity proxies instead.
"""

from __future__ import annotations

import bisect
import datetime as dt
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from app.candle_builder import resample_candles, session_date_ist
from app.candle_types import Candle
from app.ema_cross import ema_cross
from app.entry_trigger import _module1_decision
from lab.live_code import IST
from app.htf_trend_filter import HTF_MODE_DW_VETO, htf_trend_bias
from app.level_entry import level_entry
from app.pivots import classic_pivots
from app.supertrend import atr_wilder, supertrend
from app.volume_analyzer import VolumeAnalyzer

logging.getLogger("entry_trigger").setLevel(logging.WARNING)
logging.getLogger("level_entry").setLevel(logging.WARNING)

ST_TFS = (30, 10, 5, 1)
ST_ATR, ST_MULT, ST_MAJORITY = 7, 1.0, 3
EMA_FAST, EMA_SLOW = 9, 26
VOL_WINDOW = 20
OFFSETS = (-2, -1, 0, 1, 2)            # strike steps from ATM; + = further OTM for both CE and PE
ENTRY_MAX_WAIT_MIN = 2
HALF_SPREAD_PCT = 0.5                   # cost model: half of a 1 % spread
TICK = 0.05
LOOKBACK_MIN = 15                       # option liquidity features window
LAST_ENTRY_HHMM = (15, 0)               # live stops new entries well before EOD


@dataclass(frozen=True)
class OptionBook:
    """One expiry's curated option frame, grouped per contract for fast lookups."""
    expiry: dt.date
    step: float
    by_contract: Dict[str, pd.DataFrame]          # contract -> frame sorted by ts_ms
    contract_of: Dict[Tuple[float, str], str]     # (strike, cp) -> contract
    days: frozenset = frozenset()                  # IST session dates present in the file

    @classmethod
    def from_frame(cls, expiry: str, df: pd.DataFrame) -> "OptionBook":
        strikes = np.sort(df["strike"].unique())
        step = float(np.median(np.diff(strikes))) if len(strikes) > 1 else 0.0
        by = {k: g.sort_values("ts_ms").reset_index(drop=True) for k, g in df.groupby("contract")}
        cof = {(float(g["strike"].iloc[0]), str(g["cp"].iloc[0])): k for k, g in by.items()}
        days = frozenset(pd.to_datetime(df["ts_ms"], unit="ms", utc=True).dt.tz_convert(IST).dt.date.unique())
        return cls(dt.date.fromisoformat(expiry), step, by, cof, days)


@dataclass(frozen=True)
class LazyBook:
    """An expiry file known only by its dates; the full OptionBook is read when first needed.
    Keeps Phase 1 memory flat: only the expiry being replayed is in RAM (not all ~24 per stock)."""
    expiry: dt.date
    days: frozenset
    path: str

    @classmethod
    def from_path(cls, path) -> "LazyBook":
        path = Path(path)
        ts = pd.read_parquet(path, columns=["ts_ms"])["ts_ms"]
        days = frozenset(pd.to_datetime(ts, unit="ms", utc=True).dt.tz_convert(IST).dt.date.unique())
        return cls(dt.date.fromisoformat(path.stem.split("=", 1)[1]), days, str(path))

    def load(self) -> OptionBook:
        return OptionBook.from_frame(self.expiry.isoformat(), pd.read_parquet(self.path))


# ── candles ────────────────────────────────────────────────────────────────

def to_candles(df: pd.DataFrame) -> List[Candle]:
    return [Candle(ts_ms=int(t), o=float(o), h=float(h), l=float(l), c=float(c), v=float(v))
            for t, o, h, l, c, v in df[["ts_ms", "o", "h", "l", "c", "v"]].itertuples(index=False)]


def _ffill_last(ts_list: List[int], values: List[Optional[str]], at_ms: int) -> Optional[str]:
    """Value of the last CLOSED bar with ts_ms <= at_ms (ts = bar end)."""
    i = bisect.bisect_right(ts_list, at_ms) - 1
    return values[i] if i >= 0 else None


class IndicatorState:
    """Precomputes ST per TF, EMA, volume for the whole 1m series; read causally by ts."""

    def __init__(self, m1: List[Candle]):
        self.m1 = m1
        self.ts = [c.ts_ms for c in m1]
        self.st: Dict[int, Tuple[List[int], List[Optional[str]]]] = {}
        for tf in ST_TFS:
            bars = m1 if tf == 1 else resample_candles(m1, tf)
            pts = supertrend(bars, atr_period=ST_ATR, multiplier=ST_MULT)
            self.st[tf] = ([b.ts_ms for b in bars], [p.direction if p else None for p in pts])
        ema = ema_cross(m1, fast=EMA_FAST, slow=EMA_SLOW)
        self.ema_state = [p.state if p else None for p in ema]
        self.ema9 = [p.ema_fast if p else None for p in ema]
        self.ema26 = [p.ema_slow if p else None for p in ema]
        va = VolumeAnalyzer(avg_window=VOL_WINDOW)
        self.vol_signal: List[str] = []
        self.vol_surge: List[Optional[float]] = []
        for c in m1:
            r = va.analyze(c.h, c.l, c.c, c.v)       # average of the PREVIOUS bars, like live
            self.vol_signal.append(r.signal)
            self.vol_surge.append(r.volume_surge)
            va.record_candle_volume(c.v)

    def st_bias(self, at_ms: int) -> Tuple[str, Dict[str, Optional[str]]]:
        per = {f"{tf}m": _ffill_last(*self.st[tf], at_ms) for tf in ST_TFS}
        bull = sum(1 for v in per.values() if v == "bullish")
        bear = sum(1 for v in per.values() if v == "bearish")
        bias = "CALL" if bull >= ST_MAJORITY else "PUT" if bear >= ST_MAJORITY else "NEUTRAL"
        return bias, per


    def context_frame(self, days: Optional[set] = None) -> pd.DataFrame:
        """
        Per underlying minute, what Module 18 (adaptive TSL) would read live, causally at the bar
        close: close, bar range %, ATR %, Supertrend votes, EMA 9/26, last CONFIRMED swing
        low/high (fractal 2+2) and the session high/low so far. One row per minute of `days`.
        """
        n = len(self.m1)
        if n == 0:
            return pd.DataFrame()
        c = np.array([x.c for x in self.m1], float)
        h = np.array([x.h for x in self.m1], float)
        lo = np.array([x.l for x in self.m1], float)
        ts = np.array(self.ts, np.int64)
        atr = np.array([np.nan if v is None else v for v in atr_wilder(self.m1, 14)], float)
        votes = {}
        for tf in ST_TFS:
            t_list, d_list = self.st[tf]
            idx = np.searchsorted(np.array(t_list, np.int64), ts, side="right") - 1
            d = np.array([None] + list(d_list), dtype=object)[idx + 1]
            votes[tf] = d
        bull = sum((votes[tf] == "bullish").astype(int) for tf in ST_TFS)
        bear = sum((votes[tf] == "bearish").astype(int) for tf in ST_TFS)
        total = sum(np.array([v is not None for v in votes[tf]], int) for tf in ST_TFS)
        # fractal swings (SWING_LEFT/RIGHT = 2), usable only once confirmed (2 bars later)
        swing_lo = np.full(n, np.nan)
        swing_hi = np.full(n, np.nan)
        last_lo = last_hi = np.nan
        for j in range(n):
            i = j - 2
            if i >= 2:
                if lo[i] < lo[i - 1] and lo[i] < lo[i - 2] and lo[i] <= lo[i + 1] and lo[i] <= lo[i + 2]:
                    last_lo = lo[i]
                if h[i] > h[i - 1] and h[i] > h[i - 2] and h[i] >= h[i + 1] and h[i] >= h[i + 2]:
                    last_hi = h[i]
            swing_lo[j], swing_hi[j] = last_lo, last_hi
        dates = [session_date_ist(t) for t in self.ts]
        day_hi = np.empty(n)
        day_lo = np.empty(n)
        for j in range(n):
            if j and dates[j] == dates[j - 1]:
                day_hi[j], day_lo[j] = max(day_hi[j - 1], h[j]), min(day_lo[j - 1], lo[j])
            else:
                day_hi[j], day_lo[j] = h[j], lo[j]
        df = pd.DataFrame({
            "ts_ms": ts, "und_c": c, "bar_range_pct": (h - lo) / c * 100.0, "atr_pct": atr / c * 100.0,
            "st_bull": bull, "st_bear": bear, "st_total": total,
            "ema9": [np.nan if v is None else v for v in self.ema9],
            "ema26": [np.nan if v is None else v for v in self.ema26],
            "swing_lo": swing_lo, "swing_hi": swing_hi, "day_hi": day_hi, "day_lo": day_lo,
        })
        if days is not None:
            df = df[[d in days for d in dates]]
        return df.reset_index(drop=True)


# ── option lookups ─────────────────────────────────────────────────────────

def atm_strike(spot: float, step: float) -> float:
    return round(round(spot / step) * step, 4)


def strike_for(atm: float, step: float, offset: int, cp: str) -> float:
    """offset > 0 = OTM: higher strike for CE, lower for PE."""
    return round(atm + (offset if cp == "CE" else -offset) * step, 4)


def entry_bar(g: pd.DataFrame, decision_ms: int) -> Optional[pd.Series]:
    """First TRADED bar starting after the decision bar closed, within the wait window."""
    lo = decision_ms + 60_000                                # END of the next bar (ts_ms = bar end)
    hi = decision_ms + ENTRY_MAX_WAIT_MIN * 60_000
    w = g[(g["ts_ms"] >= lo) & (g["ts_ms"] <= hi) & g["traded"]]
    return None if w.empty else w.iloc[0]


def option_features(g: pd.DataFrame, decision_ms: int) -> Dict[str, Optional[float]]:
    """Contract state known at the decision bar close (bars ts_ms <= decision_ms only)."""
    past = g[g["ts_ms"] <= decision_ms]
    if past.empty:
        return {"opt_last": None, "iv": None, "delta": None, "gamma": None, "theta": None, "vega": None,
                "oi": None, "oi_chg_15m_pct": None, "opt_vol_15m": None, "traded_share_15m": None,
                "opt_age_min": None}
    last = past.iloc[-1]
    win = past[past["ts_ms"] > decision_ms - LOOKBACK_MIN * 60_000]
    oi0 = win["oi"].iloc[0] if not win.empty else None
    oi_chg = (float(last["oi"]) / float(oi0) - 1.0) * 100.0 if oi0 and oi0 > 0 and pd.notna(last["oi"]) else None
    return {
        "opt_last": float(last["c"]),
        "iv": None if pd.isna(last["iv"]) else float(last["iv"]),
        "delta": None if pd.isna(last["delta"]) else float(last["delta"]),
        "gamma": None if pd.isna(last["gamma"]) else float(last["gamma"]),
        "theta": None if pd.isna(last["theta"]) else float(last["theta"]),
        "vega": None if pd.isna(last["vega"]) else float(last["vega"]),
        "oi": None if pd.isna(last["oi"]) else float(last["oi"]),
        "oi_chg_15m_pct": None if oi_chg is None else round(oi_chg, 3),
        "opt_vol_15m": float(win["v"].sum()),
        "traded_share_15m": round(float(win["traded"].mean()), 3) if not win.empty else None,
        "opt_age_min": round((decision_ms - int(last["ts_ms"])) / 60_000.0, 2),   # staleness of last bar
    }


def cost_per_unit(price: float) -> float:
    return round(max(TICK, price * HALF_SPREAD_PCT / 100.0), 4)


# ── replay one symbol ──────────────────────────────────────────────────────

def _day_bounds(day: dt.date) -> Tuple[int, int]:
    o = dt.datetime(day.year, day.month, day.day, 9, 15, tzinfo=IST)
    c = dt.datetime(day.year, day.month, day.day, 15, 30, tzinfo=IST)
    return int(o.timestamp() * 1000), int(c.timestamp() * 1000)


def pick_book(books: List[OptionBook], day: dt.date) -> Optional[OptionBook]:
    """Nearest expiry on/after `day` whose file has bars on that day."""
    for b in sorted(books, key=lambda x: x.expiry):
        if b.expiry >= day and day in b.days:
            return b
    return None


def replay_symbol(symbol: str, m1_df: pd.DataFrame, d1_df: pd.DataFrame, books: List,
                  days: Optional[List[dt.date]] = None,
                  paths_sink: Optional[Callable[[pd.DataFrame], None]] = None,
                  context_sink: Optional[Callable[[pd.DataFrame], None]] = None) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Returns (setups, paths). `days` limits which sessions emit setups (all with option data by default).
    `books` may hold OptionBook or LazyBook items; a LazyBook is loaded when its expiry is reached and
    released when the next expiry starts. With `paths_sink`, finished paths are handed to it after each
    expiry (and the returned paths frame is empty) so they never pile up in memory.
    `context_sink` receives IndicatorState.context_frame() for the replayed days (adaptive-TSL replay)."""
    m1 = to_candles(m1_df.sort_values("ts_ms"))
    if len(m1) < 100:
        return pd.DataFrame(), pd.DataFrame()
    daily = to_candles(d1_df.sort_values("ts_ms"))
    daily_dates = [session_date_ist(c.ts_ms) for c in daily]
    st = IndicatorState(m1)
    m1_days = [session_date_ist(t) for t in st.ts]
    day_idx: Dict[dt.date, List[int]] = {}
    for i, d in enumerate(m1_days):
        day_idx.setdefault(d, []).append(i)
    want = sorted(set(days) if days else set(day_idx))

    setups: List[dict] = []
    paths: List[pd.DataFrame] = []
    kept: List[pd.DataFrame] = []
    loaded: Dict[dt.date, OptionBook] = {}

    def flush() -> None:
        if paths:
            chunk = pd.concat(paths, ignore_index=True)
            paths.clear()
            if paths_sink is not None:
                paths_sink(chunk)
            else:
                kept.append(chunk)

    def resolve(b):
        if b is None or isinstance(b, OptionBook):
            return b
        if b.expiry not in loaded:
            flush()
            loaded.clear()                      # release the previous expiry before reading the next
            loaded[b.expiry] = b.load()
        return loaded[b.expiry]

    for day in want:
        prev_daily = [c for c, d in zip(daily, daily_dates) if d < day]
        if len(prev_daily) < 2:
            continue
        piv = classic_pivots(prev_daily[-1], day.isoformat())
        htf = htf_trend_bias(prev_daily, today=day, mode=HTF_MODE_DW_VETO)
        book = resolve(pick_book(books, day))
        o_ms, c_ms = _day_bounds(day)
        idx = day_idx.get(day, [])
        for i in idx:
            bar = m1[i]
            prev_close = m1[i - 1].c if i > 0 else None    # first bar: prior session's close, as live
            if prev_close is None:
                continue
            lvl = level_entry(prev_close, bar.c, piv)
            if lvl.signal not in ("BUY CALL", "BUY PUT"):
                continue
            bias, per_tf = st.st_bias(bar.ts_ms)
            ema = st.ema_state[i] or ""
            sig, strength, reason = _module1_decision(bias, ema, lvl.signal, lvl.level, lvl.strength.lower())
            if sig not in ("BUY CALL", "BUY PUT"):
                continue
            t_local = dt.datetime.fromtimestamp(bar.ts_ms / 1000, IST)
            if (t_local.hour, t_local.minute) >= LAST_ENTRY_HHMM:
                continue
            cp = "CE" if sig == "BUY CALL" else "PE"
            vol_sig = st.vol_signal[i]
            setup_id = f"{symbol}|{bar.ts_ms}|{cp}"
            base = {
                "setup_id": setup_id, "symbol": symbol, "decision_ts_ms": bar.ts_ms, "date": day.isoformat(),
                "minute_of_day": (t_local.hour * 60 + t_local.minute) - (9 * 60 + 15),
                "weekday": day.weekday(), "side": cp, "signal_strength": strength, "level": lvl.level,
                "spot": bar.c, "prev_close": prev_close,
                "pivot_P": piv.P, "pivot_R1": piv.R1, "pivot_S1": piv.S1,
                "dist_P_pct": (bar.c / piv.P - 1) * 100 if piv.P else None,
                "st_bias": bias, **{f"st_{k}": v for k, v in per_tf.items()}, "ema_state": ema,
                "htf_bias": htf.bias, "htf_daily": htf.daily, "htf_weekly": htf.weekly, "htf_monthly": htf.monthly,
                "volume_signal": vol_sig, "volume_surge": st.vol_surge[i],
                "gate_htf_ok": htf.bias == ("CALL" if cp == "CE" else "PUT"),
                "gate_volume_ok": vol_sig in (("Bullish Volume", "Strong Bullish Volume") if cp == "CE"
                                              else ("Bearish Volume", "Strong Bearish Volume")),
                "day_range_pct_so_far": None, "expiry": None, "dte": None, "step": None,
            }
            today_bars = [m1[j] for j in idx if m1[j].ts_ms <= bar.ts_ms]
            hi_, lo_ = max(b.h for b in today_bars), min(b.l for b in today_bars)
            base["day_range_pct_so_far"] = round((hi_ - lo_) / bar.c * 100, 4)
            if book is None or book.step <= 0:
                setups.append({**base, "strike_offset": None, "entered": False, "skip_reason": "no_option_data"})
                continue
            base.update({"expiry": book.expiry.isoformat(), "dte": (book.expiry - day).days, "step": book.step})
            atm = atm_strike(bar.c, book.step)
            for off in OFFSETS:
                strike = strike_for(atm, book.step, off, cp)
                contract = book.contract_of.get((strike, cp))
                row = {**base, "strike_offset": off, "strike": strike, "contract": contract,
                       "moneyness_pct": round((bar.c / strike - 1) * 100 * (1 if cp == "CE" else -1), 4)}
                if contract is None:
                    setups.append({**row, "entered": False, "skip_reason": "no_contract"})
                    continue
                g = book.by_contract[contract]
                feats = option_features(g, bar.ts_ms)
                eb = entry_bar(g, bar.ts_ms)
                if eb is None:
                    setups.append({**row, **feats, "entered": False, "skip_reason": "no_traded_bar"})
                    continue
                entry_px = float(eb["o"])
                setups.append({**row, **feats, "entered": True, "skip_reason": "",
                               "entry_ts_ms": int(eb["ts_ms"]), "entry_price_raw": entry_px,
                               "entry_cost_per_unit": cost_per_unit(entry_px),
                               "entry_price": round(entry_px + cost_per_unit(entry_px), 4)})
                p = g[(g["ts_ms"] >= int(eb["ts_ms"])) & (g["ts_ms"] < c_ms)][
                    ["ts_ms", "o", "h", "l", "c", "v", "traded", "iv", "delta", "gamma"]].copy()
                p.insert(0, "strike_offset", off)
                p.insert(0, "setup_id", setup_id)
                paths.append(p)
    flush()
    if context_sink is not None:
        context_sink(st.context_frame(set(want)))
    s = pd.DataFrame(setups)
    pth = pd.concat(kept, ignore_index=True) if kept else pd.DataFrame()
    return s, pth
