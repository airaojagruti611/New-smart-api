"""
Coverage report for the lab's downloaded candles.

  ./run.sh check_data.py            # 1m + 1d summary per symbol
  ./run.sh check_data.py --gaps     # also list sessions with missing 1m bars
"""

from __future__ import annotations

import argparse
import datetime as dt

from lab import live_code  # noqa: F401
from lab import store

from app.history_bootstrap import IST

FULL_SESSION_BARS = 375  # 09:15-15:30


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--gaps", action="store_true", help="list sessions with < 95%% of 1m bars")
    a = ap.parse_args()

    syms = sorted(set(store.symbols_with_data("1m")) | set(store.symbols_with_data("1d")))
    if not syms:
        print(f"No data yet in {store.DATA_DIR}. Run fetch_history.py first.")
        return

    print(f"{'symbol':<12}{'1m from':>12}{'1m to':>12}{'sessions':>10}{'bars':>10}{'full%':>7}"
          f"{'1d from':>12}{'1d bars':>9}")
    for sym in syms:
        m = store.load("1m", sym)
        d = store.load("1d", sym)
        m_from = m_to = "-"
        sessions = bars = 0
        full_pct = 0.0
        short = []
        if len(m):
            day = (m["ts_ms"] // 1000).map(lambda t: dt.datetime.fromtimestamp(t, IST).date())
            per_day = day.value_counts().sort_index()
            m_from, m_to = str(per_day.index[0]), str(per_day.index[-1])
            sessions, bars = len(per_day), len(m)
            full = per_day >= 0.95 * FULL_SESSION_BARS
            full_pct = 100.0 * full.mean()
            short = [(d0, n) for d0, n in per_day.items() if n < 0.95 * FULL_SESSION_BARS]
        d_from = "-"
        if len(d):
            d_from = str(dt.datetime.fromtimestamp(int(d["ts_ms"].iloc[0]) / 1000, IST).date())
        print(f"{sym:<12}{m_from:>12}{m_to:>12}{sessions:>10}{bars:>10}{full_pct:>6.0f}%"
              f"{d_from:>12}{len(d):>9}")
        if a.gaps and short:
            print("    short sessions: " + ", ".join(f"{d0}({n})" for d0, n in short[:30])
                  + (" ..." if len(short) > 30 else ""))

    errs = []
    for sym in syms:
        for month, info in store.read_manifest("1m", sym).items():
            if info.get("status") == "error":
                errs.append(f"{sym} {month}: {info.get('error')}")
    if errs:
        print("\nFetch errors (rerun fetch_history.py to retry):")
        for e in errs:
            print("  " + e)


if __name__ == "__main__":
    main()
