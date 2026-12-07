"""
Phase 2 — outcome labels + exit-rule replay on the Phase 1 premium paths. Pure (no file I/O).

Reuses the LIVE journal engine (angel_md_redis/app/journal_engine): exit_replay.replay /
evaluate / compare_policies and recommendation.validate_candidate, so the backtest and the
live Module 20 judge exits with the same code.

Path -> observations (conservative: the order of high / low inside a 1-minute bar is unknown):
  each TRADED option minute gives two observations, first its LOW then its CLOSE, both as a
  sell price = price - half-spread cost. The high of a bar is never used, so a trailing stop
  never trails off a price the replay cannot be sure was sellable. Untraded (forward-filled)
  minutes are dropped (stale), so no exit is filled on a price that did not trade.
Time stop: min(entry + hold_minutes, 15:20 IST) like the live journal (hold 60 min default).
Costs: Angel charges.json per order on 1 lot (lot_sizes.json) + the half-spread already in
the entry price and in every exit observation.
"""

from __future__ import annotations

import datetime as dt
import json
from collections import namedtuple
from pathlib import Path
from typing import Callable, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from lab.live_code import IST
from app.journal_engine.exit_replay import (ExitPolicy, ReplayResult, TradePath, evaluate, parse_policies,
                                            replay)
from app.journal_engine.path import PathPoint
from app.journal_engine.recommendation import validate_candidate
from app.order_executor.charges import ChargeRates, charges

LAB = Path(__file__).resolve().parent
EOD_HHMM = (15, 20)
MILESTONES = (20.0, 40.0, 60.0, 100.0)

# name:sl%:trail%:activate%[:target%]  ('-' = none). BASE_POLICY is what the model learns.
DEFAULT_POLICIES = ("SL15_T10:15:10:0;SL10_T8:10:8:0;SL10_T12:10:12:0;SL15_T12_A10:15:12:10;"
                    "SL20_T15_A20:20:15:20;SL15_TGT40:15:-:0:40;SL25_NOTRAIL:25:-:0")
BASE_POLICY = "SL15_T10"


def load_lots() -> Dict[str, int]:
    d = json.loads((LAB / "lot_sizes.json").read_text(encoding="utf-8"))
    return {k: int(v) for k, v in d.items() if not k.startswith("_")}


def load_rates() -> ChargeRates:
    data = json.loads((LAB / "charges.json").read_text(encoding="utf-8"))
    f = ChargeRates.__dataclass_fields__
    return ChargeRates(**{k: float(v) for k, v in data.items() if k in f})


def cost_fn_for(rates: ChargeRates):
    return lambda side, turnover, orders: charges(side, turnover, orders, rates)["total"]


def eod_ms(ts_ms: int) -> int:
    d = dt.datetime.fromtimestamp(ts_ms / 1000, IST).date()
    return int(dt.datetime(d.year, d.month, d.day, *EOD_HHMM, tzinfo=IST).timestamp() * 1000)


def path_points(path: pd.DataFrame, half_spread_pct: float, tick: float = 0.05) -> Tuple[PathPoint, ...]:
    """Option minutes (from Phase 1 paths) -> sell-side observations, conservative low-then-close."""
    pts: List[PathPoint] = []
    for ts, lo, c, traded in path[["ts_ms", "l", "c", "traded"]].itertuples(index=False):
        if not traded:
            continue
        for t, px in ((int(ts) - 30_000, float(lo)), (int(ts), float(c))):
            cost = max(tick, px * half_spread_pct / 100.0)
            pts.append(PathPoint(ts_ms=t, bid=round(max(px - cost, 0.0), 4)))
    return tuple(pts)


def milestone_labels(points: Sequence[PathPoint], entry: float, sl_pct: float,
                     until_ms: int) -> Dict[str, object]:
    """+m % reached BEFORE the fixed SL (whole path up to the time stop), MFE / MAE."""
    stop = entry * (1 - sl_pct / 100.0)
    first_stop = None
    first_hit = {m: None for m in MILESTONES}
    hi = lo = entry
    for p in points:
        if p.ts_ms > until_ms:
            break
        hi, lo = max(hi, p.bid), min(lo, p.bid)
        if first_stop is None and p.bid <= stop:
            first_stop = p.ts_ms
        for m in MILESTONES:
            if first_hit[m] is None and p.bid >= entry * (1 + m / 100.0):
                first_hit[m] = p.ts_ms
    out: Dict[str, object] = {"mfe_pct": round((hi / entry - 1) * 100, 3), "mae_pct": round((lo / entry - 1) * 100, 3),
                              "hit_stop": first_stop is not None}
    for m in MILESTONES:
        t = first_hit[m]
        out[f"reach_{int(m)}_before_stop"] = t is not None and (first_stop is None or t < first_stop)
    return out


def label_symbol(setups: pd.DataFrame, paths: pd.DataFrame, policies: Sequence[ExitPolicy], lot: int,
                 rates: ChargeRates, hold_min: float = 60.0, half_spread_pct: float = 0.5,
                 base: str = BASE_POLICY) -> Tuple[pd.DataFrame, List[ReplayResult]]:
    """One row per ENTERED setup x strike offset: features + per-policy net % + base-policy labels."""
    entered = setups[setups["entered"].fillna(False)].copy()
    if entered.empty:
        return pd.DataFrame(), []
    grouped = {k: g.sort_values("ts_ms") for k, g in paths.groupby(["setup_id", "strike_offset"])}
    cost_fn = cost_fn_for(rates)
    base_pol = next(p for p in policies if p.name == base)
    rows, results = [], []
    for r in entered.itertuples(index=False):
        g = grouped.get((r.setup_id, r.strike_offset))
        if g is None:
            continue
        entry_ts = int(r.entry_ts_ms)
        time_stop = min(entry_ts + int(hold_min * 60_000), eod_ms(entry_ts))
        pts = path_points(g, half_spread_pct)
        tid = f"{r.setup_id}|{int(r.strike_offset)}"
        # replay from the entry bar's START so that bar's low (after the open fill) can hit the stop
        tp = TradePath(trade_id=tid, entry_px=float(r.entry_price), entry_ts_ms=entry_ts - 59_999, qty=float(lot),
                       lot_size=float(lot), points=pts, time_stop_ms=time_stop, regime=str(r.side))
        row = r._asdict()
        row["lot_size"] = lot
        row["trade_id"] = tid
        for pol in policies:
            res = replay(tp, pol, 0.0, cost_fn)
            row[f"net_pct__{pol.name}"] = res.net_pct
            row[f"net_rs__{pol.name}"] = res.net_pnl
            row[f"exit_reason__{pol.name}"] = res.exit_reason
            row[f"exit_ts__{pol.name}"] = res.exit_ts_ms
            results.append(res)
        row.update(milestone_labels(pts, float(r.entry_price), base_pol.sl_pct, time_stop))
        row["y_net_pct"] = row[f"net_pct__{base}"]
        row["y_win"] = row["y_net_pct"] > 0
        rows.append(row)
    return pd.DataFrame(rows), results


# The fields evaluate() / validate_candidate() read. Phase 2 workers save results in this slim form
# (a few columns, no exit legs) so ~7 rules x ~1M entries fit in memory on a 16 GB laptop.
SLIM_FIELDS = ("trade_id", "policy", "entry_ts_ms", "net_pct", "net_pnl", "gross_pct", "mfe_held_pct",
               "path_max_pct", "capture_ratio", "censored", "regime")
SlimResult = namedtuple("SlimResult", SLIM_FIELDS)


def results_frame(results: Sequence[ReplayResult]) -> pd.DataFrame:
    return pd.DataFrame([{f: getattr(r, f) for f in SLIM_FIELDS} for r in results], columns=list(SLIM_FIELDS))


def results_from_frame(df: pd.DataFrame) -> List[SlimResult]:
    df = df[list(SLIM_FIELDS)].astype(object).where(df[list(SLIM_FIELDS)].notna(), None)
    return [SlimResult(*row) for row in df.itertuples(index=False, name=None)]


def policy_report(results: Sequence[ReplayResult], policies: Sequence[ExitPolicy], base: str,
                  holdout_frac: float = 0.3, min_holdout: int = 30,
                  loader: Optional[Callable[[str], Sequence]] = None) -> Tuple[pd.DataFrame, List[dict]]:
    """Compare rules. Pass `loader(policy_name) -> results` instead of `results` to read one rule
    at a time (only the base rule and one other rule are in memory at once)."""
    by: Dict[str, List[ReplayResult]] = {}
    for x in results:
        by.setdefault(x.policy, []).append(x)
    get = loader or (lambda name: by.get(name, []))
    base_res = list(get(base))
    rows, vals = [], []
    for p in policies:
        res = base_res if p.name == base else list(get(p.name))
        m = evaluate(res)
        rows.append({"policy": p.name, "rule": p.describe(), **{k: m.get(k) for k in (
            "n", "win_rate", "expectancy_pct", "median_pct", "avg_winner_pct", "avg_loser_pct", "total_net_pnl",
            "max_drawdown_rs", "worst_losing_streak", "avg_mfe_capture", "big_winners_on_path",
            "big_winners_cut_short", "profit_to_loss", "sortino")}})
        if p.name != base:
            vals.append(validate_candidate(p.name, base, res, base_res, holdout_frac, min_holdout, 0.5, 20.0, 4))
        del res
    return pd.DataFrame(rows), vals


def parse(raw: Optional[str]) -> List[ExitPolicy]:
    return parse_policies(raw or DEFAULT_POLICIES)


def as_float(v) -> Optional[float]:
    try:
        f = float(v)
        return f if np.isfinite(f) else None
    except (TypeError, ValueError):
        return None
