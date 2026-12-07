"""
Download historical candles from Angel One into scenario_lab/data/ (parquet).
Separate from the live pipeline: no Redis, its own data folder.

  # 1) How far back does Angel give 1-minute data? (one symbol, ~10 requests)
  python fetch_history.py --probe SBIN

  # 2) Download (resumable - rerun any time, finished months are skipped)
  python fetch_history.py --months 24              # 1m, all symbols in symbols.txt
  python fetch_history.py --months 24 --symbols SBIN,TCS
  python fetch_history.py --daily --years 5        # daily bars

Bars are stored with ts_ms = bar END (same convention as the live pipeline),
regular session only (09:15-15:30 IST).
"""

from __future__ import annotations

import argparse
import calendar
import datetime as dt
import sys
import time
from typing import List, Optional, Tuple

from lab import live_code  # noqa: F401  (sets sys.path to the live code)
from lab import store

from app.angel_auth import login
from app.angel_rest import api_error_text, api_failed, candle_rows, fetch_candle_data, is_rate_limited
from app.candle_builder import in_session
from app.config import load_symbols
from app.history_bootstrap import IST, _row_to_candle, normalize_bar_ts
from app.scripmaster import load_scripmaster, resolve_eq_tokens

SLEEP_SEC = 0.45          # Angel historical API: stay under ~3 requests/sec
MAX_RETRIES = 4


class Angel:
    def __init__(self) -> None:
        _obj, self.token, _feed = login()

    def candles(self, info: dict, interval: str, start: dt.datetime, end: dt.datetime) -> Tuple[list, str]:
        """Returns (candles, error). Empty list + "" = no data in that window."""
        tf = {"ONE_MINUTE": "1m", "ONE_DAY": "1d"}[interval]
        for attempt in range(1, MAX_RETRIES + 1):
            body = fetch_candle_data(
                self.token,
                exchange=info["exchange"],
                symboltoken=info["token"],
                interval=interval,
                fromdate=start.strftime("%Y-%m-%d %H:%M"),
                todate=end.strftime("%Y-%m-%d %H:%M"),
            )
            time.sleep(SLEEP_SEC)
            if is_rate_limited(body):
                wait = 2.0 * attempt
                print(f"    rate limited, waiting {wait:.0f}s")
                time.sleep(wait)
                continue
            if api_failed(body):
                err = api_error_text(body)
                if "no data" in err.lower():
                    return [], ""
                if "AG8004" in err:
                    sys.exit(
                        "Angel rejected the API key for historical candles (AG8004).\n"
                        "Create a 'Historical' app on the SmartAPI portal and put its key in\n"
                        "New-smart-api/.env as ANGEL_HIST_API_KEY=... (the live pipeline is not affected)."
                        + ("" if not live_code.HIST_KEY_IN_USE else "\nANGEL_HIST_API_KEY is set but was also rejected - check it.")
                    )
                if attempt < MAX_RETRIES:
                    time.sleep(1.5 * attempt)
                    continue
                return [], err
            rows = candle_rows(body)
            out = []
            for row in rows:
                c = _row_to_candle(row)
                if c is None:
                    continue
                c = normalize_bar_ts(c, tf, source="angel")
                if tf == "1m" and not in_session(c.ts_ms):
                    continue
                out.append(c)
            return out, ""
        return [], "rate limited (gave up)"


def _resolve(symbols: List[str]) -> dict:
    sm = load_scripmaster()
    tokens = resolve_eq_tokens(sm, symbols)
    missing = [s for s in symbols if s not in tokens]
    if missing:
        print(f"WARNING no NSE-EQ token for: {', '.join(missing)} (skipped)")
    return tokens


def _month_windows(year: int, month: int) -> List[Tuple[dt.datetime, dt.datetime]]:
    """Two windows per month so no request exceeds Angel's 30-day 1m limit."""
    last = calendar.monthrange(year, month)[1]
    mk = lambda d, hh, mm: dt.datetime(year, month, d, hh, mm, tzinfo=IST)  # noqa: E731
    return [(mk(1, 9, 15), mk(15, 15, 30)), (mk(16, 9, 15), mk(last, 15, 30))]


def _months_back(n: int) -> List[Tuple[int, int]]:
    today = dt.datetime.now(IST).date()
    y, m = today.year, today.month
    out = []
    for _ in range(n):
        out.append((y, m))
        m -= 1
        if m == 0:
            y, m = y - 1, 12
    return list(reversed(out))


def probe(symbol: str) -> None:
    """Fetch one session at increasing ages to find the oldest 1m data available."""
    tokens = _resolve([symbol])
    if symbol not in tokens:
        sys.exit(1)
    api = Angel()
    today = dt.datetime.now(IST).date()
    print(f"Probing 1-minute history for {symbol} (one ~week window per age):")
    oldest_ok: Optional[dt.date] = None
    for months in (1, 3, 6, 12, 18, 24, 36, 48, 60, 84, 120):
        day = today - dt.timedelta(days=int(months * 30.4))
        start = dt.datetime.combine(day, dt.time(9, 15), IST)
        end = start + dt.timedelta(days=7, hours=6, minutes=15)
        bars, err = api.candles(tokens[symbol], "ONE_MINUTE", start, end)
        status = f"{len(bars)} bars" if bars else (f"ERROR {err}" if err else "no data")
        print(f"  {months:>3} months ago ({day}): {status}")
        if bars:
            oldest_ok = day
    print(f"\nOldest week with 1m data: {oldest_ok or 'none found'}")


def fetch_1m(symbols: List[str], months: int) -> None:
    tokens = _resolve(symbols)
    api = Angel()
    month_list = _months_back(months)
    now = dt.datetime.now(IST)
    current = (now.year, now.month)
    total_req = 0
    for i, sym in enumerate(symbols, 1):
        if sym not in tokens:
            continue
        man = store.read_manifest("1m", sym)
        for (y, m) in month_list:
            key = f"{y:04d}-{m:02d}"
            done = man.get(key, {})
            if (y, m) != current and done.get("status") in ("ok", "empty"):
                continue
            bars, errors = [], []
            for start, end in _month_windows(y, m):
                if start > now:
                    continue
                got, err = api.candles(tokens[sym], "ONE_MINUTE", start, min(end, now))
                total_req += 1
                bars.extend(got)
                if err:
                    errors.append(err)
            if bars:
                store.write_frame(store.candle_dir("1m", sym) / f"{key}.parquet", store.candles_to_frame(bars))
            status = "error" if errors else ("ok" if bars else "empty")
            days = len({dt.datetime.fromtimestamp(b.ts_ms / 1000, IST).date() for b in bars})
            man[key] = {"status": status, "bars": len(bars), "days": days,
                        "fetched": now.isoformat(timespec="seconds"), "error": "; ".join(errors)}
            store.write_manifest("1m", sym, man)
            print(f"[{i}/{len(symbols)}] {sym} {key}: {status} bars={len(bars)} days={days}"
                  + (f" ({'; '.join(errors)})" if errors else ""))
    print(f"done, {total_req} requests")


def fetch_1d(symbols: List[str], years: int) -> None:
    tokens = _resolve(symbols)
    api = Angel()
    now = dt.datetime.now(IST)
    for sym in symbols:
        if sym not in tokens:
            continue
        bars, start = [], now - dt.timedelta(days=int(years * 365.25))
        while start < now:  # Angel allows up to 2000 days of daily bars per request
            end = min(start + dt.timedelta(days=1900), now)
            got, err = api.candles(tokens[sym], "ONE_DAY", start, end)
            if err:
                print(f"{sym} 1d {start.date()}..{end.date()}: ERROR {err}")
            bars.extend(got)
            start = end + dt.timedelta(days=1)
        # drop today's bar while the session is still open
        today_close = now.replace(hour=15, minute=30, second=0, microsecond=0)
        if now < today_close:
            bars = [b for b in bars if dt.datetime.fromtimestamp(b.ts_ms / 1000, IST).date() < now.date()]
        if bars:
            store.write_frame(store.candle_dir("1d", sym) / "all.parquet", store.candles_to_frame(bars))
        print(f"{sym} 1d: {len(bars)} bars")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--probe", metavar="SYMBOL", help="find how far back 1m data goes, then exit")
    ap.add_argument("--symbols", help="comma list (default: angel_md_redis/symbols.txt)")
    ap.add_argument("--months", type=int, default=24, help="1m history depth in months (default 24)")
    ap.add_argument("--daily", action="store_true", help="fetch daily bars instead of 1m")
    ap.add_argument("--years", type=int, default=5, help="daily history depth in years (default 5)")
    a = ap.parse_args()

    if a.probe:
        probe(a.probe.strip().upper())
        return
    symbols = [s.strip().upper() for s in a.symbols.split(",")] if a.symbols else load_symbols()
    if a.daily:
        fetch_1d(symbols, a.years)
    else:
        fetch_1m(symbols, a.months)


if __name__ == "__main__":
    main()
