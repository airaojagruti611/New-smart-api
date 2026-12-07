"""
Replay the live entry rules over the curated Fyers history (AI plan Phase 1, steps 1.4-1.6).

  python replay_fyers.py                          # every symbol with option data
  python replay_fyers.py --symbols HDFCBANK,INFY
  python replay_fyers.py --workers 8              # parallel symbols (default: CPU count - 1)
  python replay_fyers.py --force                  # redo symbols already replayed

Reads  data/candles/tf=1m|1d, data/options/tf=1m   (run curate_fyers.py first)
Writes data/setups/symbol=X/setups.parquet         one row per setup x strike offset (features)
       data/setups/symbol=X/paths.parquet          option minutes from entry to close
       data/setups/symbol=X/context.parquet        underlying minute context for the adaptive-TSL replay
       reports/replay_summary.md / .csv
Offline only: no Redis, no orders.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from typing import List, Optional

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from lab import live_code, store
from lab.replay import LazyBook, replay_symbol

OPT_ROOT = live_code.DATA_DIR / "options" / "tf=1m"
OUT_ROOT = live_code.DATA_DIR / "setups"
REPORTS = live_code.LAB_DIR / "reports"
REPLAY_VERSION = 2          # bump when the replay output changes: finished stocks are then redone


def option_symbols() -> List[str]:
    return sorted(p.name.split("=", 1)[1] for p in OPT_ROOT.glob("symbol=*")) if OPT_ROOT.exists() else []


def _sig(sym: str) -> str:
    files = sorted((OPT_ROOT / f"symbol={sym}").glob("*.parquet")) + sorted(store.candle_dir("1m", sym).glob("*.parquet"))
    return f"v{REPLAY_VERSION};" + ";".join(f"{f.name}:{f.stat().st_size}:{int(f.stat().st_mtime)}" for f in files)


PATH_SCHEMA = pa.schema([("setup_id", pa.string()), ("strike_offset", pa.int64()), ("ts_ms", pa.int64()),
                         ("o", pa.float64()), ("h", pa.float64()), ("l", pa.float64()), ("c", pa.float64()),
                         ("v", pa.float64()), ("traded", pa.bool_()), ("iv", pa.float64()),
                         ("delta", pa.float64()), ("gamma", pa.float64())])


class PathsWriter:
    """Appends each expiry's option paths to one parquet file (fixed schema), so a stock's
    two years of paths are never all in memory. Always leaves a valid file, even when empty."""

    def __init__(self, path: Path):
        self.path, self.rows = path, 0
        self._w = pq.ParquetWriter(str(path), PATH_SCHEMA)

    def write(self, df: pd.DataFrame) -> None:
        if df.empty:
            return
        df = df.reindex(columns=PATH_SCHEMA.names)
        df["traded"] = df["traded"].fillna(False).astype(bool)
        self._w.write_table(pa.Table.from_pandas(df, schema=PATH_SCHEMA, preserve_index=False, safe=False))
        self.rows += len(df)

    def close(self) -> None:
        self._w.close()


def run_one(sym: str, force: bool) -> dict:
    out = OUT_ROOT / f"symbol={sym}"
    sig = _sig(sym)
    done = out / "done.json"
    if not force and done.exists() and json.loads(done.read_text(encoding="utf-8")).get("sig") == sig:
        return {"symbol": sym, "status": "unchanged", **json.loads(done.read_text(encoding="utf-8")).get("summary", {})}
    t0 = time.time()
    m1 = store.load("1m", sym)
    d1 = store.load("1d", sym)
    # only dates are read up front; each expiry's option data is loaded when reached, then released
    books = [LazyBook.from_path(p) for p in sorted((OPT_ROOT / f"symbol={sym}").glob("expiry=*.parquet"))]
    days = sorted(set().union(*[b.days for b in books])) if books else []
    out.mkdir(parents=True, exist_ok=True)
    tmp_paths = out / "paths.tmp"
    writer = PathsWriter(tmp_paths)
    try:
        ctx: list = []
        setups, _ = replay_symbol(sym, m1, d1, books, days=days, paths_sink=writer.write,
                                  context_sink=ctx.append)
    finally:
        writer.close()
    tmp = out / "setups.tmp"
    setups.to_parquet(tmp, index=False)
    tmp.replace(out / "setups.parquet")
    tmp_paths.replace(out / "paths.parquet")
    tmp = out / "context.tmp"
    (ctx[0] if ctx else pd.DataFrame()).to_parquet(tmp, index=False)
    tmp.replace(out / "context.parquet")
    n_setups = int(setups["setup_id"].nunique()) if not setups.empty else 0
    summary = {"days": len(days), "setups": n_setups,
               "rows": int(len(setups)),
               "entered": int(setups["entered"].sum()) if not setups.empty else 0,
               "path_rows": writer.rows, "seconds": round(time.time() - t0, 1)}
    done.write_text(json.dumps({"sig": sig, "summary": summary}), encoding="utf-8")
    return {"symbol": sym, "status": "ok", **summary}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--symbols")
    ap.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) - 1))
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    syms = [s.strip().upper() for s in a.symbols.split(",")] if a.symbols else option_symbols()
    if not syms:
        print("no symbols with curated option data: run curate_fyers.py first")
        return 2
    rows, failed = [], 0
    with ProcessPoolExecutor(max_workers=a.workers) as ex:
        futs = {ex.submit(run_one, s, a.force): s for s in syms}
        for f in as_completed(futs):
            try:
                r = f.result()
            except Exception as e:
                r = {"symbol": futs[f], "status": f"FAIL {e!r}"}
                failed += 1
            rows.append(r)
            print(r)
    REPORTS.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(rows).sort_values("symbol")
    df.to_csv(REPORTS / "replay_summary.csv", index=False)
    from curate_fyers import md_table
    (REPORTS / "replay_summary.md").write_text(
        "# Replay summary\n\n"
        "- `setups` = bars where Module 1 (ST + EMA + pivot) fired.\n"
        "- `rows` = setups x strike offsets ATM-2..+2.\n"
        "- `entered` = rows with a real traded option bar within 2 minutes.\n\n"
        + md_table(df) + "\n", encoding="utf-8")
    print(f"symbols={len(rows)} failed={failed} -> reports/replay_summary.md")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
