"""
Backtest + AI model, every offline phase in order (the client runs this one command):

  python run_all.py --raw "D:/fyers"                 # full run
  python run_all.py --raw ~/fyers --from 2           # re-run from Phase 2 (data already built)
  python run_all.py --raw ~/fyers --symbols HDFCBANK,INFY --min-train-months 1   # quick trial

  Phase 1   phase1.py           clean Fyers files + replay entry rules -> data/setups
  Phase 2   phase2_labels.py    label outcomes, compare exit rules      -> data/labels
  Phase 2b  phase2b_exit_learning.py  exit rules vs live ADAPTIVE_TSL per market condition, locked
                                final period, evidence for the live journal -> reports, data/journal
  Phase 3   phase3_baselines.py simple models, walk-forward             -> reports
  Phase 4   phase4_model.py     LightGBM, calibration, verdict, model   -> data/models
  Phase 4b  phase4b_backtest.py portfolio backtest on out-of-sample     -> reports

Phase 2b runs LAST because its AI_TOP scope uses Phase 4's out-of-sample picks.
Every phase is resumable / re-runnable. Results: reports/ (send back, includes backtest_evidence.sqlite3)
+ data/models/ (send back).
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", help="Fyers folder with eq_1d/ eq_1m/ fut_1m/ opt_1m/ (needed for Phase 1)")
    ap.add_argument("--symbols")
    ap.add_argument("--workers", type=int)
    ap.add_argument("--from", dest="start", default="1", choices=["1", "2", "3", "4", "4b", "2b"])
    ap.add_argument("--min-train-months", type=int, default=3)
    ap.add_argument("--base", help="exit rule the model learns (default SL15_T10)")
    a = ap.parse_args()
    sym = ["--symbols", a.symbols] if a.symbols else []
    mtm = ["--min-train-months", str(a.min_train_months)]
    p1 = [sys.executable, "phase1.py", *sym, *(["--raw", a.raw] if a.raw else []),
          *(["--workers", str(a.workers)] if a.workers else [])]
    steps = [("1", p1),
             ("2", [sys.executable, "phase2_labels.py", *sym, *(["--base", a.base] if a.base else []),
                    *(["--workers", str(a.workers)] if a.workers else [])]),
             ("3", [sys.executable, "phase3_baselines.py", *mtm]),
             ("4", [sys.executable, "phase4_model.py", *mtm]),
             ("4b", [sys.executable, "phase4b_backtest.py"]),
             ("2b", [sys.executable, "phase2b_exit_learning.py"])]     # last: AI_TOP needs Phase 4
    order = [s for s, _ in steps]
    env = {**os.environ, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"}   # Windows consoles / logs
    for name, cmd in steps[order.index(a.start):]:
        t0 = time.time()
        print(f"\n===== Phase {name}: {' '.join(cmd[1:])}", flush=True)
        rc = subprocess.call(cmd, cwd=HERE, env=env)
        print(f"===== Phase {name} finished rc={rc} in {time.time() - t0:.0f}s", flush=True)
        if rc not in (0, 1):
            print(f"stopped at Phase {name}; fix the message above and re-run with --from {name}")
            return rc
    print("\nAll phases done. Send back: scenario_lab/reports/ (incl. backtest_evidence.sqlite3) and "
          "scenario_lab/data/models/")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
