"""
run_momentum_scan.py
────────────────────
Momentum shortlist worker (app/momentum_scan.py). Tails md:ticks:eq and
md:ticks:opt from TODAY's 09:00 IST onward only — older entries (yesterday's
highs, last week's expired contracts) are never read — and every
MOMENTUM_SCAN_INTERVAL_SEC re-scores every symbol in symbols.txt.

Reads
  md:ticks:eq, md:ticks:opt          ticks (stream ids are ms timestamps -> start id = today 09:00 IST)
  md:active_expiry                   HASH underlying -> expiry the producer subscribed (run_producer.py)
  md:universe:fo, md:fo:ban          F&O universe / ban list (run_fo_universe.py)
  md:addons:latest:{SYM}             intraday_volume.increase_pct -> relative volume (run_addons.py)
  md:momentum:confirm:latest:{SYM}   Supertrend + EMA signal (run_momentum_confirm.py)

Writes
  md:momentum:shortlist              JSON {ts_ms, date, top_n, count, symbols:[...], reject_counts}, TTL
  md:momentum:scan:latest:{SYM}      full per-symbol result, TTL
  md:momentum:scan                   stream, one summary entry per scan

Publishes only from MOMENTUM_START (default 09:16 IST) to MOMENTUM_END (15:30):
before that the opening ticks are not a trend yet, and ICARE's gate (enforce
mode) treats a missing shortlist as "no trades".

Flags: --once  scan once from today's data, print the shortlist, exit (no writes with --dry-run)
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import time
from collections import deque
from typing import Deque, Dict, List, Optional, Tuple

import redis

from app.config import load_symbols
from app.logging_setup import setup_logger
from app.momentum_scan import MomentumConfig, OptSnap, StockSnap, evaluate_stock, shortlist_doc
from app.option_pricing import IST

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
STREAM_EQ = os.getenv("STREAM_EQ", "md:ticks:eq")
STREAM_OPT = os.getenv("STREAM_OPT", "md:ticks:opt")
ACTIVE_EXPIRY_KEY = os.getenv("ACTIVE_EXPIRY_KEY", "md:active_expiry")
UNIVERSE_KEY = os.getenv("FO_UNIVERSE_KEY", "md:universe:fo")
BAN_KEY = os.getenv("FO_BAN_KEY", "md:fo:ban")
ADDONS_PREFIX = os.getenv("ADDONS_LATEST_PREFIX", "md:addons:latest:")
CONFIRM_PREFIX = os.getenv("MOMENTUM_CONFIRM_LATEST_PREFIX", "md:momentum:confirm:latest:")

SHORTLIST_KEY = os.getenv("MOMENTUM_SHORTLIST_KEY", "md:momentum:shortlist")
LATEST_PREFIX = os.getenv("MOMENTUM_SCAN_LATEST_PREFIX", "md:momentum:scan:latest:")
OUT_STREAM = os.getenv("STREAM_MOMENTUM_SCAN", "md:momentum:scan")
OUT_MAXLEN = int(os.getenv("STREAM_MAXLEN_MOMENTUM_SCAN", "20000"))
TTL_SEC = int(os.getenv("MOMENTUM_SHORTLIST_TTL_SEC", "300"))

INTERVAL_SEC = float(os.getenv("MOMENTUM_SCAN_INTERVAL_SEC", "30"))
SESSION_START = os.getenv("MOMENTUM_SESSION_START", "09:00")   # first tick read
START = os.getenv("MOMENTUM_START", "09:16")                   # first publish
END = os.getenv("MOMENTUM_END", "15:30")
READ_COUNT = int(os.getenv("MOMENTUM_READ_COUNT", "20000"))
ADDON_MAX_AGE_MS = int(os.getenv("MOMENTUM_ADDON_MAX_AGE_SEC", "300")) * 1000
CONFIRM_MAX_AGE_MS = int(os.getenv("MOMENTUM_CONFIRM_MAX_AGE_SEC", "180")) * 1000
HISTORY_MIN = 20

log = setup_logger("momentum_scan")


def _f(v) -> Optional[float]:
    try:
        if v is None or v == "":
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


def _hhmm(s: str) -> dt.time:
    h, m = s.split(":")
    return dt.time(int(h), int(m))


def ist_now(now_ms: int) -> dt.datetime:
    return dt.datetime.fromtimestamp(now_ms / 1000.0, IST)


def day_start_id(day: dt.date, at: str = SESSION_START) -> str:
    """Stream id of `at` IST on `day`: producer ids are '*' (ms timestamps), so this skips every older entry."""
    start = dt.datetime.combine(day, _hhmm(at), tzinfo=IST)
    return f"{int(start.timestamp() * 1000)}-0"


def in_window(now_ms: int, start: str = START, end: str = END) -> bool:
    t = ist_now(now_ms).time()
    return _hhmm(start) <= t <= _hhmm(end)


def tick_ts(fields: dict, msg_id: str) -> int:
    ts = _f(fields.get("ts_recv"))
    if ts:
        return int(ts)
    return int(str(msg_id).split("-")[0])


def parse_eq(fields: dict, msg_id: str) -> Optional[StockSnap]:
    sym = str(fields.get("symbol") or "").strip().upper()
    ltp, pc, h, l = (_f(fields.get(k)) for k in ("ltp", "c", "h", "l"))
    if not sym or not ltp or not pc:
        return None
    return StockSnap(sym, ltp, pc, h if h else ltp, l if l else ltp, tick_ts(fields, msg_id))


def parse_opt(fields: dict, msg_id: str) -> Optional[OptSnap]:
    tsym = str(fields.get("tradingsymbol") or "").strip()
    und = str(fields.get("underlying") or "").strip().upper()
    cp = str(fields.get("cp") or "").strip().upper()
    ltp, strike = _f(fields.get("ltp")), _f(fields.get("strike"))
    if not tsym or not und or cp not in ("CE", "PE") or not ltp or strike is None:
        return None
    return OptSnap(tsym, und, str(fields.get("expiry") or ""), strike, cp, ltp,
                   _f(fields.get("o")), _f(fields.get("h")), _f(fields.get("c")),
                   _f(fields.get("bid")), _f(fields.get("ask")), tick_ts(fields, msg_id))


class ScanState:
    """Latest stock / option snapshot of TODAY plus a per-minute price history for ROC."""

    def __init__(self, day: dt.date):
        self.day = day
        self.stocks: Dict[str, StockSnap] = {}
        self.options: Dict[str, Dict[str, OptSnap]] = {}       # underlying -> tsym -> snap
        self.history: Dict[str, Deque[Tuple[int, float]]] = {}
        self.last_id = {STREAM_EQ: day_start_id(day), STREAM_OPT: day_start_id(day)}

    def on_eq(self, snap: StockSnap) -> None:
        self.stocks[snap.symbol] = snap
        h = self.history.setdefault(snap.symbol, deque())
        minute = snap.ts_ms // 60_000 * 60_000
        if h and h[-1][0] == minute:
            h[-1] = (minute, snap.ltp)
        else:
            h.append((minute, snap.ltp))
        while h and h[0][0] < snap.ts_ms - HISTORY_MIN * 60_000:
            h.popleft()

    def on_opt(self, snap: OptSnap) -> None:
        self.options.setdefault(snap.underlying, {})[snap.tradingsymbol] = snap

    def ingest(self, r: redis.Redis, block_ms: int = 0) -> int:
        n = 0
        resp = r.xread(dict(self.last_id), count=READ_COUNT, block=block_ms or None) or []
        for stream, msgs in resp:
            for msg_id, fields in msgs:
                self.last_id[stream] = msg_id
                if stream == STREAM_EQ:
                    s = parse_eq(fields, msg_id)
                    if s:
                        self.on_eq(s)
                else:
                    o = parse_opt(fields, msg_id)
                    if o:
                        self.on_opt(o)
                n += 1
        return n


def _json(r: redis.Redis, key: str) -> Optional[dict]:
    raw = r.get(key)
    if not raw:
        return None
    try:
        d = json.loads(raw)
    except Exception:
        return None
    return d if isinstance(d, dict) else None


def rvol_from_addons(doc: Optional[dict], now_ms: int) -> Optional[float]:
    if not doc or now_ms - int(_f(doc.get("ts_ms")) or 0) > ADDON_MAX_AGE_MS:
        return None
    iv = doc.get("intraday_volume") or {}
    inc = _f(iv.get("increase_pct")) if iv.get("available") else None
    return None if inc is None else 1.0 + inc / 100.0


def trend_from_confirm(doc: Optional[dict], now_ms: int) -> str:
    if not doc or now_ms - int(_f(doc.get("ts_ms")) or 0) > CONFIRM_MAX_AGE_MS:
        return ""
    return str(doc.get("signal") or "")


def scan(r: redis.Redis, state: ScanState, symbols: List[str], now_ms: int, cfg: MomentumConfig):
    active = r.hgetall(ACTIVE_EXPIRY_KEY) or {}
    universe = r.smembers(UNIVERSE_KEY) or set()
    banned = r.smembers(BAN_KEY) or set()
    results = []
    for sym in symbols:
        results.append(evaluate_stock(
            state.stocks.get(sym), list(state.options.get(sym, {}).values()), now_ms, state.day, cfg,
            symbol=sym, active_expiry=active.get(sym),
            in_universe=(sym in universe) if universe else True,
            banned=sym in banned, history=list(state.history.get(sym, ())),
            rvol=rvol_from_addons(_json(r, f"{ADDONS_PREFIX}{sym}"), now_ms),
            trend_signal=trend_from_confirm(_json(r, f"{CONFIRM_PREFIX}{sym}"), now_ms),
        ))
    doc = shortlist_doc(results, now_ms, state.day, cfg)
    if not universe:
        doc["flags"] = ["fo_universe_unavailable"]
    return results, doc


def publish(r: redis.Redis, results, doc: dict) -> None:
    p = r.pipeline()
    p.set(SHORTLIST_KEY, json.dumps(doc, separators=(",", ":")), ex=TTL_SEC)
    for res in results:
        p.set(f"{LATEST_PREFIX}{res.symbol}", json.dumps({"ts_ms": doc["ts_ms"], **res.to_dict()},
                                                           separators=(",", ":")), ex=TTL_SEC * 2)
    p.xadd(OUT_STREAM, {"ts_ms": str(doc["ts_ms"]), "count": str(doc["count"]),
                        "eligible": str(doc["eligible"]), "scanned": str(doc["scanned"]),
                        "symbols": ",".join(f"{s['symbol']}:{s['side']}:{s['score']}" for s in doc["symbols"])},
           maxlen=OUT_MAXLEN, approximate=True)
    p.execute()


def log_shortlist(doc: dict) -> None:
    log.info("SHORTLIST count=%d eligible=%d scanned=%d top=%s rejects=%s", doc["count"], doc["eligible"],
             doc["scanned"], [f"{s['symbol']}:{s['side']}:{s['score']}" for s in doc["symbols"]],
             doc["reject_counts"])


def main() -> int:
    ap = argparse.ArgumentParser(description="Momentum shortlist worker")
    ap.add_argument("--once", action="store_true", help="catch up on today's ticks, scan once, exit")
    ap.add_argument("--dry-run", action="store_true", help="with --once: print only, write nothing")
    args = ap.parse_args()

    cfg = MomentumConfig.from_env()
    symbols = [s.upper() for s in load_symbols()]
    r = redis.from_url(REDIS_URL, decode_responses=True)
    now = int(time.time() * 1000)
    state = ScanState(ist_now(now).date())
    log.info("START symbols=%d cfg=%s from=%s window=%s-%s", len(symbols), cfg, state.last_id, START, END)

    if args.once:
        while state.ingest(r):
            pass
        now = int(time.time() * 1000)
        results, doc = scan(r, state, symbols, now, cfg)
        print(json.dumps(doc, indent=1))
        if not args.dry_run:
            publish(r, results, doc)
        return 0

    last_scan = 0.0
    while True:
        try:
            now = int(time.time() * 1000)
            today = ist_now(now).date()
            if today != state.day:
                log.info("NEW_DAY %s -> %s: state reset", state.day, today)
                state = ScanState(today)
            got = state.ingest(r, block_ms=1000)
            if got >= READ_COUNT:
                continue                                  # still catching up on today's backlog
            if time.time() - last_scan < INTERVAL_SEC:
                continue
            last_scan = time.time()
            now = int(last_scan * 1000)
            if not in_window(now):
                continue
            results, doc = scan(r, state, symbols, now, cfg)
            publish(r, results, doc)
            log_shortlist(doc)
        except redis.RedisError as e:
            log.warning("REDIS_ERROR %s", e)
            time.sleep(2)


if __name__ == "__main__":
    raise SystemExit(main())
