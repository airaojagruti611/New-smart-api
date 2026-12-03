#!/usr/bin/env python3
"""
backtest/replay_market.py — Option 2: replay one recorded trading day through the pipeline.

Recorded data (angel_md_redis/data_lake, written by run_archiver_layers.py) is played back
into a SEPARATE, EMPTY Redis, at real speed, under a faked clock (libfaketime, set up by
run_replay.sh): every process — Redis, the workers and this feeder — believes it is the
replayed day, so freshness checks, the 09:20 opening window, EOD, expiry and IST-date
logic all behave exactly as they did live. No pipeline code knows it is a replay.

  prepare   refuses a live / non-empty Redis, writes the replay ScripMaster (the archived
            one of that day, else rebuilt from the recorded option ticks), seeds candle
            history (bars before the day: 1m/5m/10m/30m for the last N recorded days, 1d all),
            publishes md:active_expiry (what run_producer.py would have subscribed).
  feed      re-sends md:ticks:eq, md:ticks:opt, md:greeks:snap rows with their ORIGINAL
            stream ids, each when the (faked) clock reaches it; also refreshes
            md:greeks:latest:{UND}:{EXP} like the greeks poller and md:active_expiry:ts_ms.

Live sources NOT replayed (not recorded): futures / India VIX (run_derivs_poller.py) —
the pipeline treats them as missing (VIX regime from expected move only).

Usage (normally via run_replay.sh):
    python replay_market.py prepare --day 2026-09-21 --redis-url redis://localhost:6390/0 --run-dir runs/X
    python replay_market.py feed    --day 2026-09-21 --redis-url redis://localhost:6390/0 --to 15:35
"""

from __future__ import annotations

import argparse
import datetime as dt
import glob
import gzip
import json
import math
import os
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import urlparse

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
APP_DIR = ROOT / "angel_md_redis"
DEFAULT_LAKE = APP_DIR / "data_lake"
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))

FEED_STREAMS = {                      # data_lake folder -> Redis stream
    "md_ticks_eq": "md:ticks:eq",
    "md_ticks_opt": "md:ticks:opt",
    "md_greeks_snap": "md:greeks:snap",
}
CANDLE_STREAMS = {
    "md_candles_1m": "md:candles:1m",
    "md_candles_5m": "md:candles:5m",
    "md_candles_10m": "md:candles:10m",
    "md_candles_30m": "md:candles:30m",
    "md_candles_1d": "md:candles:1d",
}
SCRIPMASTER_ARCHIVE = "scripmaster"

Event = Tuple[str, str, Dict[str, str]]          # (stream id, stream, fields)


# ── time ──────────────────────────────────────────────────────────────────

def ist_ms(day: str, hhmm: str = "00:00") -> int:
    d = dt.date.fromisoformat(day)
    h, m = (int(x) for x in hhmm.split(":"))
    return int(dt.datetime.combine(d, dt.time(h, m), tzinfo=IST).timestamp() * 1000)


def id_ms(redis_id) -> Optional[int]:
    try:
        return int(str(redis_id).split("-", 1)[0])
    except (TypeError, ValueError):
        return None


# ── safety ────────────────────────────────────────────────────────────────

def _addr(url: str) -> Tuple[str, int, int]:
    u = urlparse(url)
    host = (u.hostname or "localhost").replace("127.0.0.1", "localhost")
    db = int((u.path or "/0").strip("/") or 0)
    return host, u.port or 6379, db


def assert_safe_target(url: str, live_url: Optional[str]) -> None:
    """Never write a replay into the live Redis (same host:port:db as REDIS_URL, or the default 6379)."""
    tgt = _addr(url)
    if live_url and tgt == _addr(live_url):
        raise SystemExit(f"REFUSED: replay Redis {url} is the live REDIS_URL ({live_url})")
    if tgt[1] == 6379:
        raise SystemExit(f"REFUSED: replay Redis {url} uses port 6379 (the live pipeline's). Use e.g. 6390.")


def live_redis_url() -> Optional[str]:
    """REDIS_URL from angel_md_redis/.env (or the project root .env), without importing the app."""
    for env in (APP_DIR / ".env", ROOT / ".env"):
        if env.exists():
            for line in env.read_text(encoding="utf-8").splitlines():
                k, _, v = line.partition("=")
                if k.strip() == "REDIS_URL" and v.strip():
                    return v.strip().strip('"').strip("'")
    return "redis://localhost:6379/0"


# ── data lake ─────────────────────────────────────────────────────────────

def lake_days(lake: Path, folder: str) -> List[str]:
    return sorted(p.name[3:] for p in (lake / f"stream={folder}").glob("dt=*") if p.is_dir())


def read_lake(lake: Path, folder: str, days: Iterable[str]) -> pd.DataFrame:
    files: List[str] = []
    for d in days:
        files += [f for f in glob.glob(str(lake / f"stream={folder}" / f"dt={d}" / "**" / "*.parquet"),
                                       recursive=True) if os.path.getsize(f) > 0]
    if not files:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(f) for f in sorted(files)], ignore_index=True)


def to_fields(row: dict) -> Dict[str, str]:
    """A parquet row back to stream fields: archiver columns (_*) dropped, NaN -> ''."""
    out: Dict[str, str] = {}
    for k, v in row.items():
        if str(k).startswith("_"):
            continue
        if v is None or (isinstance(v, float) and math.isnan(v)):
            out[k] = ""
        else:
            out[k] = str(v)
    return out


def build_events(frames: Dict[str, pd.DataFrame], start_ms: int, end_ms: int) -> List[Event]:
    """Rows of every feed stream inside [start, end], ordered by their original stream id."""
    out: List[Tuple[int, int, str, str, Dict[str, str]]] = []
    for stream, df in frames.items():
        if df is None or df.empty:
            continue
        for row in df.to_dict("records"):
            rid = str(row.get("_redis_id") or "")
            ms = id_ms(rid)
            if ms is None:
                ms = id_ms(row.get("ts_recv"))
                rid = f"{ms}-0" if ms is not None else ""
            if ms is None or not (start_ms <= ms <= end_ms):
                continue
            seq = int(rid.split("-", 1)[1]) if "-" in rid else 0
            out.append((ms, seq, rid, stream, to_fields(row)))
    out.sort(key=lambda e: (e[0], e[1], e[3]))
    seen = set()
    events: List[Event] = []
    for ms, seq, rid, stream, fields in out:
        if (stream, rid) in seen:          # a row archived twice (archiver restart) is sent once
            continue
        seen.add((stream, rid))
        events.append((rid, stream, fields))
    return events


def candle_history(lake: Path, folder: str, day: str, history_days: int) -> pd.DataFrame:
    """Closed bars BEFORE the replayed day, one per (symbol, ts_ms) (last write wins), oldest first."""
    days = [d for d in lake_days(lake, folder) if d <= day]
    if folder != "md_candles_1d":
        days = days[-(history_days + 1):]
    df = read_lake(lake, folder, days)
    if df.empty or "ts_ms" not in df.columns or "symbol" not in df.columns:
        return pd.DataFrame()
    df = df.copy()
    df["_bar"] = pd.to_numeric(df["ts_ms"], errors="coerce")
    df = df.dropna(subset=["_bar"])
    df = df[df["_bar"] < ist_ms(day)]
    if "_redis_id" in df.columns:
        df = df.sort_values("_redis_id", key=lambda s: s.map(lambda x: (id_ms(x) or 0)))
    df = df.drop_duplicates(subset=["symbol", "_bar"], keep="last").sort_values(["_bar", "symbol"])
    return df


def active_expiry(opt: pd.DataFrame, day: str) -> Dict[str, str]:
    """Underlying -> the nearest non-expired expiry seen in the day's option ticks (the producer's plan)."""
    if opt is None or opt.empty or "underlying" not in opt.columns or "expiry" not in opt.columns:
        return {}
    out: Dict[str, str] = {}
    for und, g in opt.groupby("underlying"):
        exps = sorted({str(e)[:10] for e in g["expiry"].dropna() if str(e)[:10] >= day})
        if exps:
            out[str(und).upper()] = exps[0]
    return out


# ── ScripMaster of the replayed day ───────────────────────────────────────

def archived_scripmaster(lake: Path, day: str) -> Optional[Path]:
    p = lake / SCRIPMASTER_ARCHIVE / f"OpenAPIScripMaster-{day}.json.gz"
    return p if p.exists() else None


def synth_scripmaster(current: List[dict], opt: pd.DataFrame) -> Tuple[List[dict], List[str]]:
    """
    Today's ScripMaster with its NFO options REPLACED by the contracts recorded on the replayed
    day (token, symbol, expiry, strike from the ticks; lot size / freeze qty / tick from today's
    rows of the same underlying — lot sizes can change, so this is flagged). Returns (rows, warnings).
    """
    keep = [r for r in current if not (str(r.get("exch_seg", "")).upper() == "NFO"
                                       and str(r.get("instrumenttype", "")).upper().startswith("OPT"))]
    spec: Dict[str, dict] = {}
    for r in current:
        if str(r.get("exch_seg", "")).upper() == "NFO" and str(r.get("instrumenttype", "")).upper().startswith("OPT"):
            spec.setdefault(str(r.get("name", "")).upper(), r)
    warnings: List[str] = []
    rows: List[dict] = []
    if opt is None or opt.empty:
        return keep, ["no option ticks recorded"]
    contracts = opt.drop_duplicates(subset=["tradingsymbol"])
    missing = set()
    for c in contracts.to_dict("records"):
        und = str(c.get("underlying") or "").upper()
        base = spec.get(und)
        if base is None:
            missing.add(und)
            continue
        try:
            exp = dt.date.fromisoformat(str(c.get("expiry"))[:10]).strftime("%d%b%Y").upper()
            strike = float(c.get("strike"))
        except (TypeError, ValueError):
            continue
        rows.append({
            "token": str(c.get("token") or ""), "symbol": str(c.get("tradingsymbol")), "name": und,
            "expiry": exp, "strike": f"{strike * 100:.6f}", "lotsize": base.get("lotsize", ""),
            "instrumenttype": base.get("instrumenttype", "OPTSTK"), "exch_seg": "NFO",
            "tick_size": base.get("tick_size", "5.000000"), "freeze_qty": base.get("freeze_qty", ""),
        })
    if missing:
        warnings.append(f"no current ScripMaster spec (lot size) for {sorted(missing)}: their options are skipped")
    warnings.append("ScripMaster rebuilt from recorded ticks: lot sizes / freeze qty are TODAY's values")
    return keep + rows, warnings


def write_scripmaster(lake: Path, day: str, opt: pd.DataFrame, out: Path,
                      current_path: Path = APP_DIR / "OpenAPIScripMaster.json") -> Tuple[str, List[str]]:
    """Write the replay ScripMaster to `out`. Returns (source, warnings)."""
    arch = archived_scripmaster(lake, day)
    out.parent.mkdir(parents=True, exist_ok=True)
    if arch is not None:
        with gzip.open(arch, "rb") as f:
            out.write_bytes(f.read())
        return f"archived:{arch.name}", []
    if not current_path.exists():
        raise SystemExit(f"No archived ScripMaster for {day} and no {current_path} to rebuild from")
    rows, warnings = synth_scripmaster(json.loads(current_path.read_text(encoding="utf-8")), opt)
    out.write_text(json.dumps(rows), encoding="utf-8")
    return "rebuilt_from_ticks", warnings


# ── Redis writes ──────────────────────────────────────────────────────────

def seed_candles(r, lake: Path, day: str, history_days: int) -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for folder, stream in CANDLE_STREAMS.items():
        df = candle_history(lake, folder, day, history_days)
        n = 0
        last_ms, seq = -1, 0
        p = r.pipeline(transaction=False)
        for row in df.to_dict("records"):
            ms = int(row["_bar"])
            seq = seq + 1 if ms == last_ms else 0
            last_ms = ms
            p.xadd(stream, to_fields(row), id=f"{ms}-{seq}")
            n += 1
            if n % 5000 == 0:
                p.execute()
        p.execute()
        counts[stream] = n
    return counts


def publish_active_expiry(r, plan: Dict[str, str], now_ms: int) -> None:
    if plan:
        r.delete("md:active_expiry")
        r.hset("md:active_expiry", mapping=plan)
    r.set("md:active_expiry:ts_ms", str(now_ms), ex=3600)


def side_effects(p, stream: str, fields: Dict[str, str]) -> None:
    """Keys the live source worker sets next to its stream entry."""
    if stream == "md:greeks:snap" and fields.get("data_json"):
        p.set(f"md:greeks:latest:{fields.get('underlying', '')}:{fields.get('expiry', '')}",
              fields["data_json"], ex=3600)


def feed(r, events: Sequence[Event], now_ms: Callable[[], int], sleep: Callable[[float], None] = time.sleep,
         plan: Optional[Dict[str, str]] = None, lead_ms: int = 20, progress_sec: float = 60.0,
         log: Callable[[str], None] = print) -> Dict[str, int]:
    """Send each event when now_ms() reaches its stream id (original ids kept). Never skips ahead."""
    sent: Counter = Counter()
    i, n = 0, len(events)
    last_log = last_expiry = 0.0
    while i < n:
        now = now_ms()
        due = id_ms(events[i][0]) or 0
        if due > now + lead_ms:
            sleep(min(0.25, (due - now) / 1000.0))
            continue
        p = r.pipeline(transaction=False)
        while i < n and (id_ms(events[i][0]) or 0) <= now + lead_ms:
            rid, stream, fields = events[i]
            p.xadd(stream, fields, id=rid)
            side_effects(p, stream, fields)
            sent[stream] += 1
            i += 1
        p.execute()
        if plan is not None and now - last_expiry >= 60_000:
            publish_active_expiry(r, plan, now)
            last_expiry = now
        if now - last_log >= progress_sec * 1000:
            log(f"[feed] {dt.datetime.fromtimestamp(now / 1000, IST):%H:%M:%S} IST  {i}/{n} events  {dict(sent)}")
            last_log = now
    return dict(sent)


# ── CLI ───────────────────────────────────────────────────────────────────

def _redis(url: str):
    import redis
    return redis.from_url(url, decode_responses=True)


def _feed_frames(lake: Path, day: str) -> Dict[str, pd.DataFrame]:
    return {stream: read_lake(lake, folder, [day]) for folder, stream in FEED_STREAMS.items()}


def cmd_prepare(a) -> int:
    assert_safe_target(a.redis_url, live_redis_url())
    lake, run_dir = Path(a.data_lake), Path(a.run_dir)
    if a.day not in lake_days(lake, "md_ticks_eq"):
        raise SystemExit(f"No recorded md:ticks:eq for {a.day} in {lake}. Recorded days: "
                         f"{', '.join(lake_days(lake, 'md_ticks_eq')[-10:]) or 'none'}")
    r = _redis(a.redis_url)
    if r.dbsize() and not a.allow_nonempty:
        raise SystemExit(f"REFUSED: replay Redis {a.redis_url} is not empty ({r.dbsize()} keys)")
    opt = read_lake(lake, "md_ticks_opt", [a.day])
    src, warnings = write_scripmaster(lake, a.day, opt, run_dir / "OpenAPIScripMaster.json")
    counts = seed_candles(r, lake, a.day, a.history_days)
    plan = active_expiry(opt, a.day)
    publish_active_expiry(r, plan, int(time.time() * 1000))
    manifest = {"day": a.day, "redis_url": a.redis_url, "scripmaster": src, "warnings": warnings,
                "seeded_candles": counts, "active_expiry": len(plan),
                "option_contracts": int(opt["tradingsymbol"].nunique()) if not opt.empty else 0,
                "redis_clock": str(dt.datetime.fromtimestamp(float(r.time()[0]), IST))}
    (run_dir / "manifest.json").write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    print(json.dumps(manifest, indent=1))
    return 0


def cmd_feed(a) -> int:
    assert_safe_target(a.redis_url, live_redis_url())
    lake = Path(a.data_lake)
    frames = _feed_frames(lake, a.day)
    events = build_events(frames, ist_ms(a.day, a.start), ist_ms(a.day, a.to))
    print(f"[feed] {a.day} {a.start}-{a.to} IST: {len(events)} events "
          f"({', '.join(f'{k}={len(v)}' for k, v in frames.items())})", flush=True)
    r = _redis(a.redis_url)
    sent = feed(r, events, lambda: int(time.time() * 1000),
                plan=active_expiry(frames.get("md:ticks:opt"), a.day),
                log=lambda m: print(m, flush=True))
    print(f"[feed] done: {sent}", flush=True)
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("prepare", "feed"):
        s = sub.add_parser(name)
        s.add_argument("--day", required=True, help="YYYY-MM-DD (a dt= folder in the data lake)")
        s.add_argument("--redis-url", required=True, help="the REPLAY Redis (never the live one)")
        s.add_argument("--data-lake", default=str(DEFAULT_LAKE))
    p = sub.choices["prepare"]
    p.add_argument("--run-dir", required=True)
    p.add_argument("--history-days", type=int, default=5, help="recorded days of intraday candles to seed")
    p.add_argument("--allow-nonempty", action="store_true")
    f = sub.choices["feed"]
    f.add_argument("--start", default="09:00", help="IST HH:MM of the first tick sent")
    f.add_argument("--to", default="15:35", help="IST HH:MM of the last tick sent")
    a = ap.parse_args(argv)
    return cmd_prepare(a) if a.cmd == "prepare" else cmd_feed(a)


if __name__ == "__main__":
    sys.exit(main())
