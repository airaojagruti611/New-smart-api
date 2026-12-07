"""
Phase 2 add-on — replay the LIVE adaptive trailing stop (Module 18, app/adaptive_tsl.py) on the
Fyers price paths, so it can be compared with the fixed SL / TSL rules on exactly the same trades.

The live engine's own manage() is called minute by minute (bar LOW, then CLOSE, like the fixed
rules), with what the Fyers data can supply, read causally at each moment:
  option  : bid (after half-spread), delta, gamma, IV level, days to expiry
  stock   : close, ATR %, 1-minute bar range, Supertrend votes (30/10/5/1m), EMA 9/26,
            last confirmed swing low / high, session high / low (-> Fibonacci), pivots P / R1 / S1
Not in Fyers (left missing; the engine re-weights what it has): expected move, direction score,
volume intensity, AMD phase, bid/ask imbalance, India VIX, market breadth.
So V2's VOLATILE / STRONG_TRENDING regimes cannot trigger here; NEWS_DRIVEN can (shock bar).

Two rules are added to the comparison:
  ADAPTIVE_TSL     the engine as it runs live today (V1)
  ADAPTIVE_TSL_V2  with TSL_V2_MODE=active (regime + IV level + market-structure stop)
Both keep the base rule's fixed stop (15 %), the 60-minute time stop and the 15:20 cut-off.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Dict, Optional, Sequence

import numpy as np
import pandas as pd

from app.adaptive_tsl import Snapshot, TSLConfig, manage, new_trade
from app.journal_engine.exit_replay import Leg, ReplayResult
from app.journal_engine.path import PathPoint
from app.market_structure import fib_levels


CTX_COLS = ("und_c", "bar_range_pct", "atr_pct", "st_bull", "st_bear", "st_total", "ema9", "ema26",
            "swing_lo", "swing_hi", "day_hi", "day_lo")
REASON = {"SL": "FIXED_SL", "TRAILING_STOP": "TRAILING_STOP", "TIME": "TIME", "EOD": "EOD"}


@dataclass(frozen=True)
class AdaptivePolicy:
    name: str
    v2: bool
    sl_pct: float = 15.0

    def describe(self) -> str:
        what = ("live Module 18 V2 (regime + IV level + market-structure stop)" if self.v2
                else "live Module 18 adaptive trailing stop (as running today)")
        return f"fixed SL {self.sl_pct:g}% below entry until the trail takes over; {what}"

    def to_dict(self) -> dict:
        return {"name": self.name, "kind": "adaptive", "v2": self.v2, "sl_pct": self.sl_pct}

    def config(self) -> TSLConfig:
        return TSLConfig(v2_active=self.v2)


ADAPTIVE_POLICIES = (AdaptivePolicy("ADAPTIVE_TSL", False), AdaptivePolicy("ADAPTIVE_TSL_V2", True))


class Context:
    """Underlying minute context (Phase 1 context.parquet) with causal lookup by time."""

    def __init__(self, df: pd.DataFrame):
        df = df.sort_values("ts_ms") if df is not None and not df.empty else pd.DataFrame(columns=["ts_ms", *CTX_COLS])
        self.ts = df["ts_ms"].to_numpy(np.int64)
        self.cols = {c: df[c].to_numpy(float) for c in CTX_COLS}

    def at(self, t_ms: int) -> Optional[Dict[str, float]]:
        """The last underlying bar CLOSED at or before t_ms (ts = bar end)."""
        i = int(np.searchsorted(self.ts, t_ms, side="right")) - 1
        if i < 0:
            return None
        return {c: v[i] for c, v in self.cols.items()}


def _f(v) -> Optional[float]:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if np.isfinite(x) else None


def snapshot_at(t_ms: int, bid: float, ctx: Optional[Dict[str, float]], greeks: dict, dte: Optional[int],
                pivots: Dict[str, float], eod: bool) -> Snapshot:
    c = ctx or {}
    bull, bear, total = (int(c[k]) if _f(c.get(k)) is not None else None for k in ("st_bull", "st_bear", "st_total"))
    bias = None
    if total:
        bias = "CALL" if (bull or 0) >= 3 else "PUT" if (bear or 0) >= 3 else "NEUTRAL"
    spot = _f(c.get("und_c"))
    return Snapshot(
        now_ms=int(t_ms), bid=bid, spot=spot, atr_pct=_f(c.get("atr_pct")),
        gamma=greeks.get("gamma"), delta=greeks.get("delta"), iv=greeks.get("iv"), dte=dte,
        st_bias=bias, st_bullish=bull, st_bearish=bear, st_total=total or None,
        ema9=_f(c.get("ema9")), ema26=_f(c.get("ema26")),
        und_close=spot, und_swing_low=_f(c.get("swing_lo")), und_swing_high=_f(c.get("swing_hi")),
        pivots=pivots, fib=fib_levels(_f(c.get("day_hi")), _f(c.get("day_lo"))),
        bar_range_pct=_f(c.get("bar_range_pct")), eod=eod,
    )


def greeks_points(path: pd.DataFrame) -> Dict[int, dict]:
    """Option greeks known at each sell-side observation of labels.path_points (low at ts-30s uses the
    PREVIOUS minute's greeks; close at ts uses this minute's)."""
    out: Dict[int, dict] = {}
    prev: dict = {}
    if "gamma" not in path.columns:                  # paths written before gamma was recorded
        path = path.assign(gamma=np.nan)
    for ts, traded, iv, delta, gamma in path[["ts_ms", "traded", "iv", "delta", "gamma"]].itertuples(index=False):
        cur = {"iv": _f(iv), "delta": _f(delta), "gamma": _f(gamma)}
        if traded:
            out[int(ts) - 30_000] = prev or cur
            out[int(ts)] = cur
        prev = cur
    return out


def replay_adaptive(trade_id: str, row, pts: Sequence[PathPoint], greeks: Dict[int, dict], ctx: Context,
                    policy: AdaptivePolicy, lot: int, time_stop_ms: int, eod_ms: int,
                    cost_fn: Optional[Callable] = None) -> ReplayResult:
    """One entry under the live engine. Same result fields / cost model as exit_replay.replay()."""
    entry = float(row.entry_price)
    entry_ts = int(row.entry_ts_ms) - 59_999
    cfg = policy.config()
    side = str(row.side)
    st = new_trade(trade_id, trade_id, 0, str(row.symbol), str(getattr(row, "contract", "") or ""), side, float(lot),
                   entry, round(entry * (1.0 - policy.sl_pct / 100.0), 4), entry_ts, time_stop_ms=time_stop_ms,
                   virtual=True)
    pivots = {k: v for k, v in (("P", _f(getattr(row, "pivot_P", None))), ("R1", _f(getattr(row, "pivot_R1", None))),
                                ("S1", _f(getattr(row, "pivot_S1", None)))) if v is not None}
    dte = int(row.dte) if _f(getattr(row, "dte", None)) is not None else None
    usable = [p for p in pts if p.ts_ms >= entry_ts and p.bid is not None]
    exit_px, exit_ts, reason, censored = None, None, None, False
    for p in usable:
        snap = snapshot_at(p.ts_ms, p.bid, ctx.at(p.ts_ms), greeks.get(p.ts_ms, {}), dte, pivots,
                           eod=p.ts_ms >= eod_ms)
        res = manage(st, snap, cfg)
        st = res.state
        if st.status != "ACTIVE":
            exit_px, exit_ts, reason = float(st.exit_price if st.exit_price is not None else p.bid), p.ts_ms, \
                REASON.get(st.exit_reason, st.exit_reason)
            break
    if exit_px is None:
        last = usable[-1] if usable else PathPoint(entry_ts, entry)
        exit_px, exit_ts, reason, censored = float(last.bid), last.ts_ms, "PATH_END", True
    qty = float(lot)
    gross = (exit_px - entry) * qty
    costs = cost_fn("BUY", entry * qty, 1) + cost_fn("SELL", exit_px * qty, 1) if cost_fn is not None else 0.0
    net = gross - costs
    notional = entry * qty
    held = [p.bid for p in usable if p.ts_ms <= exit_ts]
    mfe_held = (max(held + [entry]) / entry - 1.0) * 100.0
    path_max = (max([p.bid for p in usable] + [entry]) / entry - 1.0) * 100.0
    gross_pct = (exit_px / entry - 1.0) * 100.0
    return ReplayResult(
        trade_id=trade_id, policy=policy.name, entry_px=entry, qty=qty, exit_px=round(exit_px, 4),
        exit_ts_ms=int(exit_ts), exit_reason=reason, legs=(Leg(qty, round(exit_px, 4), int(exit_ts), reason),),
        gross_pnl=round(gross, 2), costs=round(costs, 2), net_pnl=round(net, 2), gross_pct=round(gross_pct, 4),
        net_pct=round(net / notional * 100.0, 4) if notional else 0.0, mfe_held_pct=round(mfe_held, 4),
        path_max_pct=round(path_max, 4), capture_ratio=round(gross_pct / mfe_held, 4) if mfe_held > 1e-9 else None,
        censored=censored, flags=(), regime=side, entry_ts_ms=entry_ts,
    )
