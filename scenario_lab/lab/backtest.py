"""
Portfolio backtest on OUT-OF-SAMPLE scores (Phase 4 walk-forward) — never on in-sample fits.

Strategies (one option per setup, 1 lot each, base exit rule outcomes from Phase 2):
  ALL_ATM         every Module 1 signal, ATM strike                       (no filter)
  LIVE_GATES_ATM  only signals passing the HTF + volume gates, ATM strike (closest to live today)
  AI              per setup, the strike offset with the best predicted net %; taken only when
                  calibrated win prob >= the month's threshold AND predicted net % > 0.
                  Threshold for month M = the TOP_FRAC quantile of the OOS scores of months < M
                  (so it never peeks at month M); months without history are skipped by ALL strategies.
Portfolio rules: max_open positions at once, one open position per stock, capital in use
<= capital x max_deploy, new entries stop for the day once the day's realised loss reaches
daily_loss_pct of capital.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class BTConfig:
    capital: float = 500_000.0
    max_open: int = 5
    max_deploy: float = 0.8
    daily_loss_pct: float = 2.0
    top_frac: float = 0.3


def thresholds(oos: pd.DataFrame, score: str, frac: float) -> Dict[str, float]:
    ms = sorted(oos["month"].unique())
    out = {}
    for i, m in enumerate(ms):
        past = oos[oos["month"] < m][score]
        if len(past) >= 50:
            out[m] = float(past.quantile(1 - frac))
    return out


def candidates(oos: pd.DataFrame, labels: pd.DataFrame, base: str, cfg: BTConfig) -> Dict[str, pd.DataFrame]:
    cols = ["trade_id", "entry_price", "lot_size", f"net_rs__{base}", f"net_pct__{base}", f"exit_ts__{base}"]
    d = oos.merge(labels[cols], on="trade_id", how="left").rename(columns={
        f"net_rs__{base}": "net_rs", f"net_pct__{base}": "net_pct", f"exit_ts__{base}": "exit_ts"})
    th = thresholds(d, "p_lgbm", cfg.top_frac)
    d = d[d["month"].isin(th)]
    out = {"ALL_ATM": d[d["strike_offset"] == 0],
           "LIVE_GATES_ATM": d[(d["strike_offset"] == 0) & d["gate_htf_ok"].astype(bool) & d["gate_volume_ok"].astype(bool)]}
    best = d.loc[d.groupby("setup_id")["pred_net_pct"].idxmax()] if not d.empty else d
    out["AI"] = best[(best["p_lgbm"] >= best["month"].map(th)) & (best["pred_net_pct"] > 0)]
    return {k: v.sort_values("entry_ts_ms") for k, v in out.items()}


def simulate(trades: pd.DataFrame, cfg: BTConfig) -> Tuple[pd.DataFrame, dict]:
    taken: List[dict] = []
    open_pos: List[Tuple[int, str, float]] = []          # (exit_ts, symbol, capital)
    day_pnl: Dict[str, float] = {}
    for r in trades.itertuples(index=False):
        t = int(r.entry_ts_ms)
        # positions that exited before this entry are closed; their P&L counts for their day
        still = []
        for ex, sym, cap, pnl, day in open_pos:
            if ex <= t:
                day_pnl[day] = day_pnl.get(day, 0.0) + pnl
            else:
                still.append((ex, sym, cap, pnl, day))
        open_pos = still
        cost = float(r.entry_price) * float(r.lot_size)
        reason = ""
        if day_pnl.get(r.date, 0.0) <= -cfg.capital * cfg.daily_loss_pct / 100.0:
            reason = "daily_loss_limit"
        elif len(open_pos) >= cfg.max_open:
            reason = "max_open"
        elif any(sym == r.symbol for _, sym, *_ in open_pos):
            reason = "symbol_open"
        elif sum(c for _, _, c, *_ in open_pos) + cost > cfg.capital * cfg.max_deploy:
            reason = "capital"
        if reason:
            continue
        open_pos.append((int(r.exit_ts), r.symbol, cost, float(r.net_rs), r.date))
        taken.append({"trade_id": r.trade_id, "symbol": r.symbol, "date": r.date, "month": r.month,
                      "entry_ts_ms": t, "exit_ts_ms": int(r.exit_ts), "strike_offset": r.strike_offset,
                      "capital_used": round(cost, 2), "net_rs": float(r.net_rs), "net_pct": float(r.net_pct)})
    tr = pd.DataFrame(taken)
    return tr, metrics(tr, cfg)


def metrics(tr: pd.DataFrame, cfg: BTConfig) -> dict:
    if tr.empty:
        return {"trades": 0}
    daily = tr.groupby("date")["net_rs"].sum().sort_index()
    eq = daily.cumsum()
    dd = (eq - eq.cummax()).min()
    wins, losses = tr[tr["net_rs"] > 0]["net_rs"], tr[tr["net_rs"] <= 0]["net_rs"]
    sd = daily.std(ddof=0)
    return {"trades": len(tr), "win_rate": round(float((tr["net_rs"] > 0).mean()), 3),
            "net_rs": round(float(tr["net_rs"].sum()), 0),
            "return_on_capital_pct": round(float(tr["net_rs"].sum()) / cfg.capital * 100, 2),
            "expectancy_pct": round(float(tr["net_pct"].mean()), 3),
            "profit_factor": round(float(wins.sum() / -losses.sum()), 3) if losses.sum() < 0 else None,
            "max_drawdown_rs": round(float(dd), 0),
            "daily_sharpe_ann": round(float(daily.mean() / sd * np.sqrt(250)), 2) if sd > 0 else None,
            "trading_days": int(daily.size)}


def monthly(tr: pd.DataFrame) -> pd.DataFrame:
    if tr.empty:
        return pd.DataFrame()
    return tr.groupby("month").agg(trades=("net_rs", "size"), net_rs=("net_rs", "sum"),
                                   win_rate=("net_rs", lambda s: (s > 0).mean())).round(3).reset_index()
