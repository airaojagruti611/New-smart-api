"""
Phase 4b — portfolio backtest of ALL signals vs LIVE gates vs the AI filter, on out-of-sample scores.

  python phase4b_backtest.py
  python phase4b_backtest.py --capital 500000 --max-open 5 --daily-loss-pct 2 --top-frac 0.3

Reads  data/models/oos_predictions.parquet (Phase 4), data/labels/labels.parquet (Phase 2)
Writes reports/phase4b_backtest.md, reports/backtest_trades_<STRATEGY>.csv, reports/backtest_equity.csv
"""

from __future__ import annotations

import argparse

import pandas as pd

from curate_fyers import md_table
from lab import live_code
from lab.backtest import BTConfig, candidates, monthly, simulate
from lab.dataset import MODELS, load

REPORTS = live_code.LAB_DIR / "reports"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--capital", type=float, default=500_000)
    ap.add_argument("--max-open", type=int, default=5)
    ap.add_argument("--daily-loss-pct", type=float, default=2.0)
    ap.add_argument("--top-frac", type=float, default=0.3)
    a = ap.parse_args()
    cfg = BTConfig(capital=a.capital, max_open=a.max_open, daily_loss_pct=a.daily_loss_pct, top_frac=a.top_frac)
    p = MODELS / "oos_predictions.parquet"
    if not p.exists():
        print("no out-of-sample predictions: run phase4_model.py first")
        return 2
    labels, _, meta = load()
    cands = candidates(pd.read_parquet(p), labels, meta["base_policy"], cfg)
    rows, eq = [], []
    REPORTS.mkdir(parents=True, exist_ok=True)
    month_tables = []
    for name, c in cands.items():
        tr, m = simulate(c, cfg)
        rows.append({"strategy": name, "signals": len(c), **m})
        tr.to_csv(REPORTS / f"backtest_trades_{name}.csv", index=False)
        if not tr.empty:
            d = tr.groupby("date")["net_rs"].sum().cumsum().rename(name)
            eq.append(d)
            month_tables += [f"### {name}", "", md_table(monthly(tr)), ""]
    res = pd.DataFrame(rows)
    if eq:
        pd.concat(eq, axis=1).sort_index().ffill().fillna(0).to_csv(REPORTS / "backtest_equity.csv")
    lines = ["# Phase 4b — portfolio backtest (out-of-sample months only)", "",
             f"Capital Rs {cfg.capital:,.0f}; max {cfg.max_open} open; 1 lot per trade; daily loss stop "
             f"{cfg.daily_loss_pct}%; exit rule {meta['base_policy']}; all charges + half-spread included. "
             f"AI takes the top {int(cfg.top_frac * 100)} % by calibrated score (threshold from EARLIER months only).",
             "", md_table(res), "",
             "- **signals** = candidates before the portfolio rules.",
             "- **trades** = trades actually taken.", "",
             "Past results on historical data; not a promise of future returns.", "",
             "## By month", ""] + month_tables
    (REPORTS / "phase4b_backtest.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(res.to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
