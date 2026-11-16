"""
run_vacuum_zone.py
───────────────────────
Liquidity Vacuum Zone publisher (pure logic: app/vacuum_zone.py). Feeds
Module 8's vacuum_zone multiplier input (run_expected_move.py).

Reads every VACUUM_EVAL_SEC:
  md:candles:1m                 today's (IST) closed 1m bars per symbol -> volume profile
  md:oi:latest:{TRADINGSYMBOL}  per-contract open_interest (run_oi_analysis.py) -> strike OI map
  md:bidask:latest:{SYM}        spot mid (fallback: last 1m close)

Emits:
  Stream : md:vacuum:signal
  Key    : md:vacuum:latest:{SYM}
     vacuum_above / vacuum_below ("1" / "0" / "" unknown), above_zone_lo/hi,
     below_zone_lo/hi, zones (JSON), oi_walls, oi_thin, n_bars, reason
"""

from __future__ import annotations

import datetime as dt
import json
import os
import time
from typing import Dict, Optional

import redis

from app.candle_io import read_last_candles_multi
from app.config import load_symbols
from app.logging_setup import setup_logger
from app.vacuum_zone import VacuumResult, detect

try:
    from zoneinfo import ZoneInfo
    IST = ZoneInfo("Asia/Kolkata")
except Exception:  # pragma: no cover
    IST = dt.timezone(dt.timedelta(hours=5, minutes=30))

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
CANDLES_1M = os.getenv("STREAM_CANDLES_1M", "md:candles:1m")
OI_LATEST_PREFIX = os.getenv("OI_LATEST_PREFIX", "md:oi:latest:")
BIDASK_LATEST_PREFIX = os.getenv("BIDASK_LATEST_PREFIX", "md:bidask:latest:")

OUT_STREAM = os.getenv("STREAM_VACUUM", "md:vacuum:signal")
OUT_MAXLEN = int(os.getenv("STREAM_MAXLEN_VACUUM", "20000"))
LATEST_KEY_PREFIX = os.getenv("VACUUM_LATEST_PREFIX", "md:vacuum:latest:")
LATEST_TTL_SEC = int(os.getenv("VACUUM_LATEST_TTL_SEC", "600"))

EVAL_SEC = float(os.getenv("VACUUM_EVAL_SEC", "60"))
SESSION_BARS = int(os.getenv("VACUUM_SESSION_BARS", "375"))
MAX_OI_AGE_MS = int(float(os.getenv("VACUUM_MAX_OI_AGE_SEC", "300")) * 1000)
MAX_SPOT_AGE_MS = int(float(os.getenv("VACUUM_MAX_SPOT_AGE_SEC", "120")) * 1000)

log = setup_logger("vacuum_zone")


def _f(v) -> Optional[float]:
    try:
        if v is None or v == "":
            return None
        return float(v)
    except Exception:
        return None


def load_strike_oi(r: redis.Redis, now_ms: int) -> Dict[str, Dict[float, float]]:
    """underlying -> strike -> call OI + put OI, from fresh md:oi:latest:* docs."""
    out: Dict[str, Dict[float, float]] = {}
    for key in r.scan_iter(match=f"{OI_LATEST_PREFIX}*", count=1000):
        try:
            doc = json.loads(r.get(key) or "")
        except Exception:
            continue
        if not isinstance(doc, dict):
            continue
        ts = _f(doc.get("ts_ms"))
        if ts is None or now_ms - ts > MAX_OI_AGE_MS:
            continue
        und = str(doc.get("underlying") or "").strip().upper()
        strike = _f(doc.get("strike"))
        oi = _f(doc.get("open_interest"))
        if not und or strike is None or strike <= 0 or oi is None:
            continue
        book = out.setdefault(und, {})
        book[strike] = book.get(strike, 0.0) + oi
    return out


def to_payload(sym: str, now_ms: int, res: VacuumResult) -> Dict[str, str]:
    def b(v: Optional[bool]) -> str:
        return "" if v is None else ("1" if v else "0")

    def z(zone, attr):
        return "" if zone is None else str(getattr(zone, attr))

    return {
        "ts_ms": str(now_ms),
        "symbol": sym,
        "spot": str(res.spot),
        "vacuum_above": b(res.vacuum_above),
        "vacuum_below": b(res.vacuum_below),
        "above_zone_lo": z(res.above_zone, "lo"),
        "above_zone_hi": z(res.above_zone, "hi"),
        "below_zone_lo": z(res.below_zone, "lo"),
        "below_zone_hi": z(res.below_zone, "hi"),
        "zones": json.dumps([[zz.lo, zz.hi, zz.volume_share] for zz in res.zones], separators=(",", ":")),
        "oi_walls": json.dumps(res.oi_walls, separators=(",", ":")),
        "oi_thin": json.dumps(res.oi_thin, separators=(",", ":")),
        "n_bars": str(res.n_bars),
        "reason": res.reason,
    }


def main() -> None:
    symbols = sorted(set(load_symbols()))
    r = redis.from_url(REDIS_URL, decode_responses=True)
    log.info("START eval=%ss -> %s + %s{SYM} symbols=%d", EVAL_SEC, OUT_STREAM, LATEST_KEY_PREFIX, len(symbols))
    while True:
        now_ms = int(time.time() * 1000)
        today = dt.datetime.now(IST).date()
        try:
            candles = read_last_candles_multi(r, CANDLES_1M, symbols, SESSION_BARS)
            chain = load_strike_oi(r, now_ms)
        except Exception:
            log.exception("input read failed")
            time.sleep(EVAL_SEC)
            continue
        for sym in symbols:
            try:
                cs = [c for c in candles.get(sym, [])
                      if dt.datetime.fromtimestamp(c.ts_ms / 1000.0, IST).date() == today]
                spot = None
                try:
                    ba = json.loads(r.get(f"{BIDASK_LATEST_PREFIX}{sym}") or "{}")
                    ts = _f(ba.get("ts_ms"))
                    if ts is not None and now_ms - ts <= MAX_SPOT_AGE_MS:
                        spot = _f(ba.get("mid"))
                except Exception:
                    spot = None
                if spot is None and cs:
                    spot = cs[-1].c
                if not spot:
                    continue
                res = detect(spot, cs, chain.get(sym))
                payload = to_payload(sym, now_ms, res)
                r.xadd(OUT_STREAM, payload, maxlen=OUT_MAXLEN, approximate=True)
                r.set(f"{LATEST_KEY_PREFIX}{sym}", json.dumps(payload, separators=(",", ":")), ex=LATEST_TTL_SEC)
                log.debug("LOGIC symbol=%s spot=%s above=%s below=%s zones=%d reason=%s",
                          sym, spot, res.vacuum_above, res.vacuum_below, len(res.zones), res.reason)
            except Exception:
                log.exception("vacuum eval failed symbol=%s", sym)
        time.sleep(EVAL_SEC)


if __name__ == "__main__":
    main()
