"""
Scenario study: does a "Strong" volume signal (surge) predict a bigger move
in its direction than a plain Bullish/Bearish signal - and which surge
definition does that best?  rolling-20 (live) vs time-of-day, x thresholds.

  ./run.sh study_volume_surge.py
  ./run.sh study_volume_surge.py --config scenarios/volume_surge.json --symbols SBIN,TCS

For each scenario, over the SAME bars (bars where every scenario has an
average, so time-of-day warm-up days are excluded for all):
  strong%      share of bars flagged Strong
  open5%       share of Strong signals that fall in 09:15-09:20
  fwdN_bps     mean move N minutes later in the signal's direction (bps)
  hit15%       % of signals where the 15-min move went the signal's way
  lift15_bps   Strong fwd15 minus plain-signal fwd15 (> 0 = surge adds value)

This measures signal quality on the underlying only - no option prices, no
costs, no entry/exit rules. It ranks surge definitions; it is not P&L.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path

import pandas as pd

from lab import live_code
from lab import store
from lab.volume_surge import add_session_columns, avg_volume, classify, forward_returns

DIRECTION = {
    "Strong Bullish Volume": 1, "Bullish Volume": 1,
    "Strong Bearish Volume": -1, "Bearish Volume": -1,
}


def run(config: dict, symbols: list[str]) -> tuple[pd.DataFrame, dict]:
    scen = config["scenarios"]
    mins = config.get("forward_minutes", [5, 15, 30])
    frames = []
    for sym in symbols:
        df = store.load("1m", sym)
        if len(df) < 500:
            continue
        df = add_session_columns(df)
        df = df[df["v"] > 0].reset_index(drop=True)
        fwd = forward_returns(df, mins)
        avgs = {s["name"]: avg_volume(df, s) for s in scen}
        common = pd.concat(avgs.values(), axis=1).notna().all(axis=1)
        for s in scen:
            sig = classify(df, avgs[s["name"]], float(s["threshold"]))
            part = pd.concat([df[["session", "minute"]], fwd], axis=1)
            part["signal"], part["scenario"], part["symbol"] = sig, s["name"], sym
            frames.append(part[common])
    if not frames:
        raise SystemExit("not enough data - run import_datalake.py or fetch_history.py first")
    allb = pd.concat(frames, ignore_index=True)
    info = {
        "symbols": int(allb["symbol"].nunique()),
        "sessions": int(allb.groupby("symbol")["session"].nunique().median()),
        "first": str(allb["session"].min()), "last": str(allb["session"].max()),
        "bars_per_scenario": int(len(allb) // len(scen)),
    }

    rows = []
    for name, g in allb.groupby("scenario", sort=False):
        d = g["signal"].map(DIRECTION)
        strong = g["signal"].str.startswith("Strong")
        plain = d.notna() & ~strong
        row = {"scenario": name, "strong%": 100 * strong.mean(),
               "open5%": 100 * (g.loc[strong, "minute"] < 5).mean() if strong.any() else float("nan")}
        for n in mins:
            row[f"fwd{n}_bps"] = (g.loc[strong, f"fwd{n}"] * d[strong]).mean()
        hit = (g.loc[strong, "fwd15"] * d[strong]).dropna()
        row["hit15%"] = 100 * (hit > 0).mean() if len(hit) else float("nan")
        plain15 = (g.loc[plain, "fwd15"] * d[plain]).mean()
        row["plain_fwd15_bps"] = plain15
        row["lift15_bps"] = row["fwd15_bps"] - plain15
        row["n_strong"] = int(strong.sum())
        rows.append(row)
    return pd.DataFrame(rows), info


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default="scenarios/volume_surge.json")
    ap.add_argument("--symbols", help="comma list (default: every symbol with 1m data)")
    a = ap.parse_args()

    config = json.loads(Path(a.config).read_text())
    symbols = [s.strip().upper() for s in a.symbols.split(",")] if a.symbols else store.symbols_with_data("1m")
    res, info = run(config, symbols)

    print(f"Data: {info['symbols']} symbols, {info['first']} .. {info['last']} "
          f"(~{info['sessions']} sessions), {info['bars_per_scenario']} comparable bars per scenario")
    if info["sessions"] < 60:
        print("CAUTION: under ~60 sessions - treat as a smoke test, not a result.")
    pd.set_option("display.width", 200)
    print(res.round(2).to_string(index=False))

    out = live_code.LAB_DIR / "reports" / f"volume_surge_{dt.date.today()}.csv"
    out.parent.mkdir(exist_ok=True)
    res.to_csv(out, index=False)
    print(f"\nsaved {out}")


if __name__ == "__main__":
    main()
