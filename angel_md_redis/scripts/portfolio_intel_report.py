"""
scripts/portfolio_intel_report.py — Portfolio Intelligence historical engine (offline).

Builds the md:portfolio:intel:model document from closed trades and archived
market-state snapshots (logic: app/portfolio_intel/historical.py):

  * as-of join: each trade gets the md:portfolio:intel:stream snapshot in force AT
    entry (never a later one — no look-ahead)
  * chronological walk-forward validation (expanding window) on NET pnl
  * probability calibration (reliability table, Brier, ECE)
  * regime-aware performance (vol regime, side x regime, breadth participation)
  * drift monitor (PSI + live win rate vs validated) -> OK / DEGRADED / DISABLED
  * historical analogues of the CURRENT state (md:portfolio:intel:latest)

Thin data degrades to status INSUFFICIENT_DATA (the worker then treats drift as
"nothing to judge yet", confidence multiplier 1.0). Read-only unless --publish /
--backfill-vol-history.

    python scripts/portfolio_intel_report.py                      # print report (Redis + data_lake)
    python scripts/portfolio_intel_report.py --publish            # also SET md:portfolio:intel:model
    python scripts/portfolio_intel_report.py --backfill-vol-history   # seed md:vol:history:{SYM} from
                                                                      # data_lake 1-min candles
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import sys
import time
from typing import Dict, List, Tuple

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.chdir(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.portfolio_intel.config import IntelConfig  # noqa: E402
from app.portfolio_intel.historical import build_model_doc, rolling_vol_samples  # noqa: E402

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
JOURNAL_STREAM = os.getenv("STREAM_JOURNAL", "md:journal")
INTEL_STREAM = os.getenv("STREAM_PORTFOLIO_INTEL", "md:portfolio:intel:stream")
INTEL_KEY = os.getenv("PI_INTEL_KEY", "md:portfolio:intel:latest")
MODEL_KEY = os.getenv("PI_MODEL_KEY", "md:portfolio:intel:model")
VOL_HISTORY_PREFIX = os.getenv("PI_VOL_HISTORY_PREFIX", "md:vol:history:")
VOL_HISTORY_MAX = int(os.getenv("PI_VOL_HISTORY_MAX", "3000"))
LAKE = os.getenv("DATA_LAKE_DIR", "data_lake")


def _parquet_rows(stream: str) -> List[dict]:
    files = [f for f in glob.glob(f"{LAKE}/stream={stream.replace(':', '_')}/**/*.parquet", recursive=True)
             if os.path.getsize(f) > 0]
    if not files:
        return []
    import pandas as pd
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    return df.astype(object).where(df.notna(), None).to_dict("records")


def _redis():
    try:
        import redis
        r = redis.from_url(REDIS_URL, decode_responses=True)
        r.ping()
        return r
    except Exception as e:
        print(f"[portfolio_intel_report] Redis unavailable ({e}); data_lake only")
        return None


def _stream_rows(r, stream: str) -> List[dict]:
    if r is None:
        return []
    try:
        return [f for _id, f in r.xrange(stream, "-", "+")]
    except Exception:
        return []


def _dedupe(rows: List[dict], key: str) -> List[dict]:
    seen, out = set(), []
    for x in rows:
        k = x.get(key) or id(x)
        if k in seen:
            continue
        seen.add(k)
        out.append(x)
    return out


def load_inputs(r) -> Tuple[List[dict], List[dict], dict]:
    journal = _dedupe(_parquet_rows(JOURNAL_STREAM) + _stream_rows(r, JOURNAL_STREAM), "trade_id")
    snaps = _dedupe(_parquet_rows(INTEL_STREAM) + _stream_rows(r, INTEL_STREAM), "ts_ms")
    snaps = [{k: v for k, v in s.items() if k != "data"} for s in snaps]
    cur = {}
    if r is not None:
        try:
            latest = json.loads(r.get(INTEL_KEY) or "{}")
            m = latest.get("market") or {}
            cur = {"breadth_pct": m.get("breadth_pct"), "coverage_pct": m.get("coverage_pct"),
                   "vol_regime": m.get("regime")}
            last = snaps[-1] if snaps else {}
            cur["vol_percentile"] = last.get("vol_percentile")
            cur["breadth_5m"] = last.get("breadth_5m")
        except Exception:
            cur = {}
    return journal, snaps, {k: v for k, v in cur.items() if v not in (None, "")}


def backfill_vol_history(r, cfg: IntelConfig, step: int = 5) -> Dict[str, int]:
    """Seed md:vol:history:{SYM} with rolling realised-vol samples from archived 1-min candles."""
    by_sym: Dict[str, List[Tuple[int, float]]] = {}
    for row in _parquet_rows("md:candles:1m"):
        try:
            by_sym.setdefault(str(row["symbol"]).upper(), []).append((int(float(row["ts_ms"])), float(row["c"])))
        except (KeyError, TypeError, ValueError):
            continue
    out = {}
    for sym, pts in sorted(by_sym.items()):
        samples = rolling_vol_samples(pts, cfg.rv_window_bars, step, cfg.bars_per_year)[-VOL_HISTORY_MAX:]
        if not samples or r is None:
            out[sym] = len(samples)
            continue
        key = f"{VOL_HISTORY_PREFIX}{sym}"
        existing = {json.loads(x).get("ts_ms") for x in r.lrange(key, 0, -1) or []}
        new = [s for s in samples if s["ts_ms"] not in existing]
        if new:
            # list is newest-first (worker LPUSHes); backfill goes to the OLD end
            r.rpush(key, *[json.dumps(s, separators=(",", ":")) for s in sorted(new, key=lambda s: -s["ts_ms"])])
            r.ltrim(key, 0, VOL_HISTORY_MAX - 1)
        out[sym] = len(new)
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--publish", action="store_true", help=f"SET {MODEL_KEY}")
    ap.add_argument("--backfill-vol-history", action="store_true")
    ap.add_argument("--live-n", type=int, default=30, help="newest trades treated as the live drift sample")
    ap.add_argument("--min-trades", type=int, default=40)
    args = ap.parse_args()
    cfg = IntelConfig.from_env()
    r = _redis()
    if args.backfill_vol_history:
        res = backfill_vol_history(r, cfg)
        print(f"vol history backfill: {sum(res.values())} samples over {len(res)} symbols"
              + ("" if r is not None else " (dry run: no Redis)"))
    journal, snaps, cur = load_inputs(r)
    now_ms = int(time.time() * 1000)
    doc = build_model_doc(journal, snaps, cur, now_ms, cfg.model_version, args.live_n, args.min_trades)
    print(json.dumps({k: v for k, v in doc.items() if k not in ("walk_forward",)}, indent=2, default=str))
    wf = doc.get("walk_forward") or {}
    for f in wf.get("folds") or []:
        print(f"fold train={f['train']} test={f['test']} brier={f['brier']} hit={f['hit_rate']} "
              f"net={f['all_net_pnl']} taken_net={f['taken_net_pnl']}")
    if args.publish and r is not None:
        r.set(MODEL_KEY, json.dumps(doc, separators=(",", ":"), default=str))
        print(f"published {MODEL_KEY} status={doc.get('status')} drift={(doc.get('drift') or {}).get('status')}")


if __name__ == "__main__":
    main()
