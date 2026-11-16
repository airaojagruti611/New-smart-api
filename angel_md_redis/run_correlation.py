"""
run_correlation.py
───────────────────────
Correlation input for ICARE (pure logic: app/correlation.py). Exposes a
value only; ICARE / Trade Ranking decide how to use it.

Reads every CORR_EVAL_SEC:
  md:candles:1m              last CORR_BARS closed 1m bars per symbol
  md:position:open:*         open positions (symbol + CE/PE side)

Emits:
  Key : md:correlation:latest:{SYM}
        ts_ms, n_open, max_corr_ce, with_ce, max_corr_pe, with_pe, unknown (JSON),
        pairs (JSON {OTHER: corr})
        max_corr_{side} = highest side-aware correlation of a NEW long {side}
        trade on SYM with any open position ("" when no open position / no data)
  Key : md:correlation:matrix:latest   (JSON matrix {SYM: {OTHER: corr}}, samples {SYM: {OTHER: n bars}},
                                        min_overlap, ts_ms) - ICARE's fallback when a pair lacks daily history
  Stream : md:correlation:signal        one cycle summary per run (ts_ms, symbols, pairs, n_open)
"""

from __future__ import annotations

import json
import os
import time
from typing import Dict, List, Optional, Tuple

import redis

from app.candle_io import read_last_candles_multi
from app.config import load_symbols
from app.correlation import MIN_OVERLAP, correlation_matrix_with_samples, exposure_correlation, position_option_side
from app.logging_setup import setup_logger

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
CANDLES_1M = os.getenv("STREAM_CANDLES_1M", "md:candles:1m")
POSITION_OPEN_PREFIX = os.getenv("POSITION_OPEN_PREFIX", "md:position:open:")
LATEST_PREFIX = os.getenv("CORRELATION_LATEST_PREFIX", "md:correlation:latest:")
MATRIX_KEY = os.getenv("CORRELATION_MATRIX_KEY", "md:correlation:matrix:latest")
OUT_STREAM = os.getenv("STREAM_CORRELATION", "md:correlation:signal")
OUT_MAXLEN = int(os.getenv("STREAM_MAXLEN_CORRELATION", "5000"))
TTL_SEC = int(os.getenv("CORRELATION_TTL_SEC", "900"))
EVAL_SEC = float(os.getenv("CORR_EVAL_SEC", "60"))
BARS = int(os.getenv("CORR_BARS", "120"))

log = setup_logger("correlation")


def load_open_book(r: redis.Redis) -> List[Tuple[str, str]]:
    out = []
    for key in r.scan_iter(match=f"{POSITION_OPEN_PREFIX}*", count=500):
        try:
            doc = json.loads(r.get(key) or "")
        except Exception:
            continue
        if not isinstance(doc, dict):
            continue
        sym = str(doc.get("symbol") or "").strip().upper()
        side = position_option_side(doc)
        if sym and side:
            out.append((sym, side))
    return out


def payload_for(sym: str, now_ms: int, book, matrix: Dict[str, Dict[str, float]]) -> Dict[str, str]:
    e = exposure_correlation(sym, book, matrix)

    def s(v: Optional[float]) -> str:
        return "" if v is None else str(v)

    return {
        "ts_ms": str(now_ms),
        "symbol": sym,
        "n_open": str(e.n_open),
        "max_corr_ce": s(e.max_corr_ce),
        "with_ce": e.with_ce,
        "max_corr_pe": s(e.max_corr_pe),
        "with_pe": e.with_pe,
        "unknown": json.dumps(e.unknown),
        "pairs": json.dumps(matrix.get(sym, {}), separators=(",", ":")),
    }


def matrix_doc(now_ms: int, matrix: Dict[str, Dict[str, float]], samples: Dict[str, Dict[str, int]]) -> dict:
    return {"ts_ms": now_ms, "matrix": matrix, "samples": samples, "min_overlap": MIN_OVERLAP}


def main() -> None:
    symbols = sorted(set(load_symbols()))
    r = redis.from_url(REDIS_URL, decode_responses=True)
    log.info("START eval=%ss bars=%d -> %s{SYM} + %s", EVAL_SEC, BARS, LATEST_PREFIX, MATRIX_KEY)
    while True:
        now_ms = int(time.time() * 1000)
        try:
            matrix, samples = correlation_matrix_with_samples(read_last_candles_multi(r, CANDLES_1M, symbols, BARS))
            book = load_open_book(r)
            r.set(MATRIX_KEY, json.dumps(matrix_doc(now_ms, matrix, samples), separators=(",", ":")), ex=TTL_SEC)
            for sym in symbols:
                r.set(f"{LATEST_PREFIX}{sym}", json.dumps(payload_for(sym, now_ms, book, matrix),
                                                          separators=(",", ":")), ex=TTL_SEC)
            n_pairs = sum(len(v) for v in matrix.values()) // 2
            r.xadd(OUT_STREAM, {"ts_ms": str(now_ms), "symbols": str(len(symbols)),
                                "pairs": str(n_pairs), "n_open": str(len(book))},
                   maxlen=OUT_MAXLEN, approximate=True)
            log.debug("LOGIC symbols=%d pairs=%d open=%d", len(symbols), n_pairs, len(book))
        except Exception:
            log.exception("correlation cycle failed")
        time.sleep(EVAL_SEC)


if __name__ == "__main__":
    main()
