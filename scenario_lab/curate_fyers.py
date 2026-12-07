"""
Curate the downloaded Fyers parquet into the lab store + write a quality report
(AI plan Phase 1, steps 1.2 and 1.3). Offline: no Redis, no orders.

  ./run.sh curate_fyers.py                     # everything under data/raw/fyers
  ./run.sh curate_fyers.py --symbols HDFCBANK  # subset
  ./run.sh curate_fyers.py --force             # redo files already curated

Writes
  data/candles/tf=1m/symbol=X/YYYY-MM.parquet      (Fyers only fills timestamps the lab lacks)
  data/candles/tf=1d/symbol=X/all.parquet
  data/futures/tf=1m/symbol=X/expiry=E.parquet
  data/options/tf=1m/symbol=X/expiry=E.parquet     (+ traded flag; stubs skipped)
  data/manifest/fyers_curated.json                 (raw file size/mtime -> resume)
  reports/fyers_quality.csv + reports/fyers_quality.md

One file at a time, so memory stays at one raw file (largest opt file ~ tens of MB).
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd

from lab import fyers, live_code, store

MANIFEST = live_code.DATA_DIR / "manifest" / "fyers_curated.json"
REPORTS = live_code.LAB_DIR / "reports"


def _sig(p: Path) -> str:
    st = p.stat()
    return f"{st.st_size}:{int(st.st_mtime)}"


def _load_manifest() -> Dict[str, dict]:
    return json.loads(MANIFEST.read_text(encoding="utf-8")) if MANIFEST.exists() else {}


def _save_manifest(m: Dict[str, dict]) -> None:
    MANIFEST.parent.mkdir(parents=True, exist_ok=True)
    MANIFEST.write_text(json.dumps(m, indent=1, sort_keys=True), encoding="utf-8")


def _raw_files(kind: str, symbols: Optional[set]) -> List[Path]:
    root = fyers.RAW_DIR / kind
    if not root.exists():
        return []
    files = sorted(root.rglob("*.parquet"))
    return [f for f in files if symbols is None or f.stem.upper() in symbols]


def do_eq_1m(f: Path) -> dict:
    sym = f.stem.upper()
    out, stats = fyers.curate_eq_1m(pd.read_parquet(f))
    for month, part in out.groupby(fyers.month_of(out["ts_ms"])):
        path = store.candle_dir("1m", sym) / f"{month}.parquet"
        existing = pd.read_parquet(path) if path.exists() else None
        store.write_frame(path, fyers.merge_keep_existing(existing, part))
    return stats


def do_eq_1d(f: Path) -> dict:
    sym = f.stem.upper()
    out, stats = fyers.curate_eq_1d(pd.read_parquet(f))
    path = store.candle_dir("1d", sym) / "all.parquet"
    existing = pd.read_parquet(path) if path.exists() else None
    store.write_frame(path, fyers.merge_keep_existing(existing, out))
    return stats


def do_fut_1m(f: Path) -> dict:
    out, stats = fyers.curate_fut_1m(pd.read_parquet(f))
    fyers.write_parquet(fyers.fut_path(f.stem, f.parent.name), out)
    return stats


def do_opt_1m(f: Path) -> dict:
    raw = pd.read_parquet(f)
    if fyers.is_stub(raw):
        return {"rows_in": int(len(raw)), "stub": 1}
    out, stats = fyers.curate_opt_1m(raw)
    fyers.write_parquet(fyers.opt_path(f.stem, f.parent.name), out)
    return stats


HANDLERS = {"eq_1d": do_eq_1d, "eq_1m": do_eq_1m, "fut_1m": do_fut_1m, "opt_1m": do_opt_1m}


def quality_rows(symbols: Optional[set]) -> List[dict]:
    rows: List[dict] = []
    opt_root = live_code.DATA_DIR / "options" / "tf=1m"
    syms = sorted(set(store.symbols_with_data("1m")) |
                  {p.name.split("=", 1)[1] for p in opt_root.glob("symbol=*")} if opt_root.exists()
                  else set(store.symbols_with_data("1m")))
    for sym in syms:
        if symbols is not None and sym not in symbols:
            continue
        eq = store.load("1m", sym)
        row = {"symbol": sym, **{f"eq_{k}": v for k, v in fyers.eq_quality(eq).items()}}
        opts = sorted((opt_root / f"symbol={sym}").glob("expiry=*.parquet")) if opt_root.exists() else []
        row["opt_expiries"] = len(opts)
        agg = []
        for p in opts:
            q = fyers.opt_quality(pd.read_parquet(p), eq)
            q["expiry"] = p.stem.split("=", 1)[1]
            agg.append(q)
        if agg:
            a = pd.DataFrame(agg)
            row.update({"opt_days": int(a["days"].sum()), "opt_traded_pct": round(a["traded_pct"].mean(), 1),
                        "opt_iv_missing_pct": round(a["iv_missing_pct"].mean(), 1),
                        "opt_greeks_missing_pct": round(a["greeks_missing_pct"].mean(), 1),
                        "opt_bad_delta": int(a["bad_delta"].sum()),
                        "opt_atm3_coverage_pct": (round(a["atm3_coverage_pct"].dropna().mean(), 1)
                                                  if a["atm3_coverage_pct"].notna().any() else None)})
        rows.append(row)
    return rows


def md_table(df: pd.DataFrame) -> str:
    cols = list(df.columns)
    out = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for _, r in df.iterrows():
        out.append("| " + " | ".join("" if pd.isna(r[c]) else str(r[c]) for c in cols) + " |")
    return "\n".join(out)


def write_report(rows: List[dict], file_stats: Dict[str, dict]) -> None:
    REPORTS.mkdir(parents=True, exist_ok=True)
    q = pd.DataFrame(rows)
    q.to_csv(REPORTS / "fyers_quality.csv", index=False)
    totals: Dict[str, int] = {}
    for s in file_stats.values():
        for k, v in s.get("stats", {}).items():
            totals[k] = totals.get(k, 0) + int(v)
    with_opt = int((q.get("opt_expiries", pd.Series(dtype=int)) > 0).sum()) if not q.empty else 0
    lines = [
        "# Fyers data quality report",
        "",
        f"Symbols with data: **{len(q)}**; with option data: **{with_opt}**.",
        "",
        "## Cleaning totals (all curated files)",
        "",
        "| item | count |", "|---|---|",
        *[f"| {k} | {v} |" for k, v in sorted(totals.items())],
        "",
        "Meaning:",
        "- `outside_session`: bars before 09:15 / from 15:30 IST, dropped.",
        "- `filled_bars`: option minutes with no trade (Fyers forward-fill), kept with `traded=False`.",
        "- `stub`: raw option files too small to use, skipped.",
        "",
        "## Per symbol",
        "",
        "- `eq_full_days` = days with all 375 one-minute bars.",
        "- `opt_atm3_coverage_pct` = % of days where ATM±3 strikes, CE and PE, all traded at least once.",
        "",
        md_table(q) if not q.empty else "(no data)",
        "",
    ]
    (REPORTS / "fyers_quality.md").write_text("\n".join(lines), encoding="utf-8")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--symbols", help="comma-separated subset")
    ap.add_argument("--kinds", default="eq_1d,eq_1m,fut_1m,opt_1m")
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    symbols = {s.strip().upper() for s in a.symbols.split(",")} if a.symbols else None
    manifest = _load_manifest()
    done = skipped = failed = 0
    for kind in [k.strip() for k in a.kinds.split(",") if k.strip()]:
        for f in _raw_files(kind, symbols):
            key = str(f.relative_to(fyers.RAW_DIR))
            sig = _sig(f)
            if not a.force and manifest.get(key, {}).get("sig") == sig:
                skipped += 1
                continue
            try:
                stats = HANDLERS[kind](f)
            except Exception as e:                      # keep going; the report lists failures
                print(f"FAIL {key}: {e!r}")
                manifest[key] = {"sig": "", "error": repr(e)}
                failed += 1
                continue
            manifest[key] = {"sig": sig, "stats": stats}
            done += 1
            print(f"ok   {key} {stats}")
        _save_manifest(manifest)
    write_report(quality_rows(symbols), manifest)
    print(f"curated={done} skipped(unchanged)={skipped} failed={failed} -> reports/fyers_quality.md")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
