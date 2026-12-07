"""
Phase 2 — label every Phase 1 entry and compare exit rules on the same premium paths.

  python phase2_labels.py
  python phase2_labels.py --hold-min 60 --half-spread 0.5 --base SL15_T10
  python phase2_labels.py --workers 4                      # stocks in parallel (default CPU-1)
  python phase2_labels.py --policies "A:15:10:0;B:10:12:0;C:20:-:0:40"   # name:sl:trail:activate[:target]

Reads  data/setups/symbol=X/{setups,paths}.parquet   (Phase 1)
Writes data/labels/parts/symbol=X/                    per-stock labels + exit results (resumable)
       data/labels/labels.parquet                     one row per entry: features + outcomes
       reports/phase2_exit_policies.md / .csv         every rule vs the base rule, with
                                                      chronological holdout + walk-forward verdicts
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from concurrent.futures import ProcessPoolExecutor, as_completed

import pandas as pd

from lab import live_code
from lab.labels import (BASE_POLICY, label_symbol, load_lots, load_rates, parse, policy_report,
                        results_frame, results_from_frame)
from curate_fyers import md_table

SETUPS = live_code.DATA_DIR / "setups"
OUT = live_code.DATA_DIR / "labels"
PARTS = OUT / "parts"
REPORTS = live_code.LAB_DIR / "reports"


def _sig(d, settings: str) -> str:
    files = [d / "setups.parquet", d / "paths.parquet"]
    raw = settings + ";" + ";".join(f"{f.stat().st_size}:{int(f.stat().st_mtime)}" for f in files)
    return hashlib.sha1(raw.encode()).hexdigest()


def label_one(sym: str, policies_raw, base: str, hold_min: float, half_spread: float, lot: int,
              force: bool) -> dict:
    """One stock: label its entries and save labels + slim exit results under data/labels/parts/."""
    d = SETUPS / f"symbol={sym}"
    out = PARTS / f"symbol={sym}"
    sig = _sig(d, f"{policies_raw}|{base}|{hold_min}|{half_spread}|{lot}")
    done = out / "done.json"
    if not force and done.exists() and json.loads(done.read_text(encoding="utf-8")).get("sig") == sig:
        return {"symbol": sym, "status": "unchanged", "rows": json.loads(done.read_text(encoding="utf-8")).get("rows", 0)}
    lab, res = label_symbol(pd.read_parquet(d / "setups.parquet"), pd.read_parquet(d / "paths.parquet"),
                            parse(policies_raw), lot, load_rates(), hold_min, half_spread, base)
    out.mkdir(parents=True, exist_ok=True)
    for name, df in (("labels", lab), ("results", results_frame(res))):
        tmp = out / f"{name}.tmp"
        df.to_parquet(tmp, index=False)
        tmp.replace(out / f"{name}.parquet")
    done.write_text(json.dumps({"sig": sig, "rows": len(lab)}), encoding="utf-8")
    return {"symbol": sym, "status": "ok", "rows": len(lab)}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--policies")
    ap.add_argument("--base", default=BASE_POLICY)
    ap.add_argument("--hold-min", type=float, default=60.0, help="time stop after entry (live default 60)")
    ap.add_argument("--half-spread", type=float, default=0.5, help="%% of premium paid on entry AND exit")
    ap.add_argument("--symbols")
    ap.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) - 1),
                    help="stocks labelled in parallel (default: CPU count - 1)")
    ap.add_argument("--force", action="store_true", help="relabel stocks already done with the same settings")
    a = ap.parse_args()
    policies = parse(a.policies)
    if a.base not in {p.name for p in policies}:
        print(f"base policy {a.base} not in --policies")
        return 2
    lots = load_lots()
    want = {s.strip().upper() for s in a.symbols.split(",")} if a.symbols else None
    syms, missing_lot = [], []
    for d in sorted(SETUPS.glob("symbol=*")):
        sym = d.name.split("=", 1)[1]
        if want and sym not in want:
            continue
        if not (d / "setups.parquet").exists() or not (d / "paths.parquet").exists():
            continue
        if not lots.get(sym):
            missing_lot.append(sym)
            continue
        syms.append(sym)
    if not syms:
        print("nothing to label: run phase1.py first")
        return 2
    failed = []
    with ProcessPoolExecutor(max_workers=max(1, a.workers)) as ex:
        futs = {ex.submit(label_one, s, a.policies, a.base, a.hold_min, a.half_spread, lots[s], a.force): s
                for s in syms}
        for f in as_completed(futs):
            try:
                r = f.result()
                print(f"{r['symbol']}: {r['rows']} labelled entries ({r['status']})")
            except Exception as e:
                failed.append(futs[f])
                print(f"{futs[f]}: FAIL {e!r}")
    parts = [PARTS / f"symbol={s}" for s in syms if s not in failed and (PARTS / f"symbol={s}" / "labels.parquet").exists()]
    frames = [pd.read_parquet(p / "labels.parquet") for p in parts]
    frames = [f for f in frames if not f.empty]
    if not frames:
        print("no labelled entries")
        return 2
    labels = pd.concat(frames, ignore_index=True).sort_values("entry_ts_ms").reset_index(drop=True)
    del frames
    labels.to_parquet(OUT / "labels.parquet", index=False)
    (OUT / "labels_meta.json").write_text(json.dumps({
        "base_policy": a.base, "policies": [p.to_dict() for p in policies], "hold_min": a.hold_min,
        "half_spread_pct": a.half_spread, "rows": len(labels), "symbols": len(parts),
        "symbols_without_lot_size": missing_lot, "symbols_failed": failed}, indent=1), encoding="utf-8")

    def load_policy(name: str):
        """One rule's results across every stock (read from disk, so all rules are never in RAM together)."""
        dfs = [pd.read_parquet(p / "results.parquet", filters=[("policy", "==", name)]) for p in parts]
        dfs = [x for x in dfs if not x.empty]
        return results_from_frame(pd.concat(dfs, ignore_index=True)) if dfs else []

    table, vals = policy_report([], policies, a.base, loader=load_policy)
    REPORTS.mkdir(parents=True, exist_ok=True)
    table.to_csv(REPORTS / "phase2_exit_policies.csv", index=False)
    lines = ["# Phase 2 — exit rules compared on the same historical premium paths", "",
             f"Entries labelled: **{len(labels)}** across {labels['symbol'].nunique()} stocks, "
             f"{labels['date'].min()} to {labels['date'].max()}. Base rule (what the AI learns): **{a.base}**.",
             f"Costs: Angel charges per order on 1 lot + {a.half_spread}% half-spread on entry and every exit; "
             f"time stop {a.hold_min:g} min / 15:20. Exits fill on the bar LOW then CLOSE (conservative).", "",
             "## All rules (all entries, ATM-2..ATM+2)", "", md_table(table.drop(columns=["rule"])), "",
             "## Each rule vs the base rule on UNSEEN later trades (last 30 %) + walk-forward", ""]
    lines += [f"- {v['text']}" for v in vals]
    lines += ["", "## Rule definitions", ""] + [f"- **{p.name}**: {p.describe()}" for p in policies]
    lines += ["", "## Base-rule outcome by strike offset (ATM = 0, + = OTM)", "",
              md_table(labels.groupby("strike_offset").agg(n=("y_win", "size"), win_rate=("y_win", "mean"),
                                                         expectancy_pct=("y_net_pct", "mean"),
                                                         reach_40=("reach_40_before_stop", "mean"))
                       .round(3).reset_index())]
    if missing_lot:
        lines += ["", f"Skipped (no lot size in lab/lot_sizes.json): {', '.join(missing_lot)}"]
    if failed:
        lines += ["", f"FAILED (left out, see console): {', '.join(sorted(failed))}"]
    (REPORTS / "phase2_exit_policies.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"labels={len(labels)} -> data/labels/labels.parquet, reports/phase2_exit_policies.md")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
