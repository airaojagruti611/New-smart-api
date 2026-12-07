"""
AI plan Phase 1 in one command: curate the Fyers files, then replay the live entry rules.

  python phase1.py --raw "D:/fyers"            # folder holding eq_1d/ eq_1m/ fut_1m/ opt_1m/
  python phase1.py --raw ~/fyers --workers 12 --symbols HDFCBANK,INFY

Results: data/setups/symbol=X/{setups,paths}.parquet and reports/*.md (send reports + data/setups back).
Resumable: run it again after adding files; finished work is skipped.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", help="Fyers folder (eq_1d, eq_1m, fut_1m, opt_1m inside); default data/raw/fyers")
    ap.add_argument("--symbols")
    ap.add_argument("--workers", type=int)
    a = ap.parse_args()
    env = dict(os.environ)
    if a.raw:
        raw = Path(a.raw).expanduser().resolve()
        if not (raw / "opt_1m").is_dir():
            print(f"{raw} has no opt_1m/ folder: point --raw at the folder that contains eq_1d, eq_1m, opt_1m")
            return 2
        env["FYERS_RAW_DIR"] = str(raw)
    sym = ["--symbols", a.symbols] if a.symbols else []
    steps = [[sys.executable, "curate_fyers.py", *sym],
             [sys.executable, "replay_fyers.py", *sym, *(["--workers", str(a.workers)] if a.workers else [])]]
    for cmd in steps:
        print(">>", " ".join(cmd), flush=True)
        rc = subprocess.call(cmd, cwd=HERE, env=env)
        if rc not in (0, 1):                     # 1 = some files failed; the reports list them
            return rc
    print("\nDone. Reports: reports/fyers_quality.md, reports/replay_summary.md  Data: data/setups/")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
