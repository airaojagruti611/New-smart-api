"""
Derivatives REST poller: futures OI build-up + India VIX.

Writes
  md:oi:futures:latest:{SYM}   {"symbol","ts_ms","buildup_type", window/interval/day
                                OI + price changes, ltp, oi, legs, ...}
                                (read by run_exit_engine.py; falls back to the
                                option-chain vote md:oi:underlying:* when absent/stale)
  md:vix:latest                {"value","ltp","vix","ts_ms","prev_close","change_pct",...}
                                (read by run_portfolio_intel.py and run_icare.py)
  md:derivs:cycle              stream, one entry per cycle: tokens/requests/failed/written counts

Source: Angel getMarketData (POST /rest/secure/angelbroking/market/v1/quote/,
mode FULL, field `opnInterest`). Futures are NOT added to the WebSocket — the WS
token budget is spent on ~20 stocks x +/-10 strikes. One request carries up to
50 tokens; 20 symbols x 2 contract months + VIX = 41 tokens = 1 request/cycle.

Auth: app.angel_auth.login() (ANGEL_API_KEY = the md-producer key, same as
run_greeks_only.py) and app.angel_rest headers (public-IP handling for AG8004).

Env
  DERIVS_POLL_SEC              60     seconds between cycles
  DERIVS_REQ_SLEEP_SEC         1.1    pause between quote requests (quote API ~1 req/s)
  DERIVS_RATE_LIMIT_BACKOFF_SEC 3     wait before the single retry of a rate-limited request
  DERIVS_MAX_TOKENS            50     tokens per request
  DERIVS_OI_CHG_PCT_MIN        0.5    |OI change %| for a non-neutral build-up
  DERIVS_PRICE_CHG_PCT_MIN     0.05   |price change %| for a non-neutral build-up
  DERIVS_WINDOW_SEC            300    build-up lookback window
  DERIVS_FUT_ROLL_DAYS         3      roll the primary contract this many days before expiry
  DERIVS_FUT_MONTHS            2      contract months summed for OI (roll-neutral)
  DERIVS_POLL_OFF_HOURS        0      1 = poll outside 09:15-15:30 IST Mon-Fri too
  DERIVS_ENABLE_FUTURES / DERIVS_ENABLE_VIX   1
  DERIVS_KEY_TTL_SEC           86400  TTL of the latest keys (last value kept across errors)
  OI_FUTURES_LATEST_PREFIX     md:oi:futures:latest:
  DERIVS_VIX_KEY               md:vix:latest
"""

from __future__ import annotations

import datetime as dt
import json
import os
import time
from typing import Callable, Dict, List, Optional, Sequence, Tuple

from app import derivs as D
from app.logging_setup import setup_logger

log = setup_logger("derivs_poller")

QUOTE_URL = "https://apiconnect.angelone.in/rest/secure/angelbroking/market/v1/quote/"
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


def _env_f(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except ValueError:
        return default


def _env_b(name: str, default: bool) -> bool:
    return str(os.getenv(name, "1" if default else "0")).strip().lower() in ("1", "true", "yes", "on")


POLL_SEC = _env_f("DERIVS_POLL_SEC", 60)
REQ_SLEEP_SEC = _env_f("DERIVS_REQ_SLEEP_SEC", 1.1)
RATE_LIMIT_BACKOFF_SEC = _env_f("DERIVS_RATE_LIMIT_BACKOFF_SEC", 3)
MAX_TOKENS = int(_env_f("DERIVS_MAX_TOKENS", D.MAX_TOKENS_PER_REQUEST))
POLL_OFF_HOURS = _env_b("DERIVS_POLL_OFF_HOURS", False)
ENABLE_FUT = _env_b("DERIVS_ENABLE_FUTURES", True)
ENABLE_VIX = _env_b("DERIVS_ENABLE_VIX", True)
KEY_TTL_SEC = int(_env_f("DERIVS_KEY_TTL_SEC", 86400))
FUT_PREFIX = os.getenv("OI_FUTURES_LATEST_PREFIX", "md:oi:futures:latest:")
VIX_KEY = os.getenv("DERIVS_VIX_KEY", "md:vix:latest")
STATUS_STREAM = os.getenv("DERIVS_STATUS_STREAM", "md:derivs:cycle")   # one entry per cycle (health)

AUTH_ERROR_CODES = {"AG8001", "AG8002", "AG8003"}   # invalid / expired / missing token


def config_from_env() -> D.DerivsConfig:
    return D.DerivsConfig(
        oi_chg_pct_min=_env_f("DERIVS_OI_CHG_PCT_MIN", 0.5),
        price_chg_pct_min=_env_f("DERIVS_PRICE_CHG_PCT_MIN", 0.05),
        window_sec=_env_f("DERIVS_WINDOW_SEC", 300),
        roll_days=int(_env_f("DERIVS_FUT_ROLL_DAYS", 3)),
        months=int(_env_f("DERIVS_FUT_MONTHS", 2)),
    )


class AuthError(RuntimeError):
    pass


def in_market_hours(now: Optional[dt.datetime] = None) -> bool:
    now = now or dt.datetime.now(IST)
    if now.weekday() >= 5:
        return False
    return "09:15" <= now.strftime("%H:%M") < "15:30"


def is_rate_limited(body: Optional[dict]) -> bool:
    """Angel answers over-limit calls with HTTP 403 / "exceeding access rate"."""
    if not isinstance(body, dict):
        return False
    msg = str(body.get("message") or body.get("msg") or "").lower()
    return "access rate" in msg or "exceeding" in msg or body.get("http_status") == 429


def error_code(body: Optional[dict]) -> str:
    if not isinstance(body, dict):
        return ""
    return str(body.get("errorcode") or body.get("errorCode") or "").upper()


def make_rest_fetch(auth_token: str, timeout: int = 15) -> Callable[[str, Dict[str, List[str]]], dict]:
    """getMarketData over app.angel_rest's request helper (same headers / AG8004 handling as greeks)."""
    from app.angel_rest import _request_json

    def fetch(mode: str, exchange_tokens: Dict[str, List[str]]) -> dict:
        return _request_json(QUOTE_URL, auth_token, {"mode": mode, "exchangeTokens": exchange_tokens}, timeout)

    return fetch


def scripmaster_resolver(symbols: Sequence[str], cfg: D.DerivsConfig) -> Callable[[dt.date], Dict[str, D.FutSet]]:
    def resolve(today: dt.date) -> Dict[str, D.FutSet]:
        from app.scripmaster import load_scripmaster
        df = load_scripmaster()
        fut = df[(df["exch_seg"] == "NFO") & (df["instrumenttype"].isin(D.FUT_TYPES))]
        return D.resolve_futures(fut.to_dict("records"), symbols, today, cfg.roll_days, cfg.months)
    return resolve


class DerivsPoller:
    def __init__(self, r, fetch: Optional[Callable[[str, Dict[str, List[str]]], dict]], symbols: Sequence[str],
                 resolver: Callable[[dt.date], Dict[str, D.FutSet]], cfg: Optional[D.DerivsConfig] = None,
                 *, sleep: Callable[[float], None] = time.sleep, enable_fut: bool = ENABLE_FUT,
                 enable_vix: bool = ENABLE_VIX, req_sleep: float = REQ_SLEEP_SEC,
                 max_tokens: int = MAX_TOKENS):
        self.r = r
        self.fetch = fetch
        self.symbols = [s.strip().upper() for s in symbols if s.strip()]
        self.resolver = resolver
        self.cfg = cfg or config_from_env()
        self.sleep = sleep
        self.enable_fut = enable_fut
        self.enable_vix = enable_vix
        self.req_sleep = req_sleep
        self.max_tokens = max_tokens
        self.futs: Dict[str, D.FutSet] = {}
        self.resolved_day: Optional[dt.date] = None
        self.state: Dict[str, D.SymState] = {}

    # ── contracts ─────────────────────────────────────────────────
    def ensure_contracts(self, today: dt.date) -> None:
        if not self.enable_fut or self.resolved_day == today:
            return
        try:
            futs = self.resolver(today)
        except Exception as e:
            log.warning("FUT_RESOLVE_FAILED day=%s err=%r (keeping %d previous)", today, e, len(self.futs))
            return
        self.futs = {s: futs[s] for s in self.symbols if s in futs}
        self.resolved_day = today
        missing = [s for s in self.symbols if s not in self.futs]
        log.info("FUT_CONTRACTS day=%s %s missing=%s", today,
                 {s: [c.tradingsymbol for c in fs.contracts] for s, fs in self.futs.items()}, missing)

    def _state(self, sym: str, day: str) -> D.SymState:
        st = self.state.get(sym)
        if st is None:
            raw = self.r.get(f"{FUT_PREFIX}{sym}")
            try:
                doc = json.loads(raw) if raw else None
            except (TypeError, ValueError):
                doc = None
            st = self.state[sym] = D.restore_state(doc, day)
        return st

    # ── REST ──────────────────────────────────────────────────────
    def _call(self, batch: Dict[str, List[str]]) -> dict:
        body = self.fetch("FULL", batch)
        if is_rate_limited(body):
            log.info("QUOTE_RATE_LIMITED backoff=%.1fs then one retry", RATE_LIMIT_BACKOFF_SEC)
            self.sleep(RATE_LIMIT_BACKOFF_SEC)
            body = self.fetch("FULL", batch)
        return body

    def fetch_quotes(self, pairs: Sequence[Tuple[str, str]]) -> Tuple[Dict[Tuple[str, str], dict], int]:
        from app.angel_rest import api_error_text, api_failed
        quotes: Dict[Tuple[str, str], dict] = {}
        failed = 0
        for i, batch in enumerate(D.batch_exchange_tokens(pairs, self.max_tokens)):
            if i:
                self.sleep(self.req_sleep)
            try:
                body = self._call(batch)
            except Exception as e:
                failed += 1
                log.warning("QUOTE_REQUEST_ERROR batch=%d err=%r", i, e)
                continue
            if api_failed(body) and not D.parse_quotes(body):
                code = error_code(body)
                if code in AUTH_ERROR_CODES:
                    raise AuthError(api_error_text(body))
                failed += 1
                log.warning("QUOTE_FAILED batch=%d %s%s", i, api_error_text(body),
                            "  (AG8004: wrong API key — must be the md-producer ANGEL_API_KEY)"
                            if code == "AG8004" else "")
                continue
            quotes.update(D.parse_quotes(body))
            miss = D.unfetched(body)
            if miss:
                log.info("QUOTE_UNFETCHED batch=%d %s", i, miss[:10])
        return quotes, failed

    # ── cycle ─────────────────────────────────────────────────────
    def poll_once(self, now_ms: int, today: dt.date) -> dict:
        self.ensure_contracts(today)
        pairs: List[Tuple[str, str]] = []
        if self.enable_fut:
            for fs in self.futs.values():
                pairs += [(c.exchange, c.token) for c in fs.contracts]
        if self.enable_vix:
            pairs.append((D.VIX_EXCHANGE, D.VIX_TOKEN))
        stats = {"tokens": len(pairs), "requests": 0, "failed": 0, "fut_written": 0, "fut_skipped": 0,
                 "vix_written": 0}
        if not pairs:
            return stats
        stats["requests"] = len(D.batch_exchange_tokens(pairs, self.max_tokens))
        quotes, stats["failed"] = self.fetch_quotes(pairs)
        day = today.isoformat()

        for sym, fs in self.futs.items() if self.enable_fut else ():
            obs = D.futures_observation(fs, quotes)
            if obs is None or D.is_stale_feed(obs.get("exch_feed_time"), today):
                stats["fut_skipped"] += 1
                continue
            payload = D.update_and_build(sym, fs, obs, self._state(sym, day), now_ms, day, self.cfg)
            self.r.set(f"{FUT_PREFIX}{sym}", json.dumps(payload, separators=(",", ":")), ex=KEY_TTL_SEC)
            stats["fut_written"] += 1

        if self.enable_vix:
            row = quotes.get((D.VIX_EXCHANGE, D.VIX_TOKEN))
            vix = D.vix_payload(row, now_ms)
            if vix and not D.is_stale_feed(vix.get("exch_feed_time"), today):
                self.r.set(VIX_KEY, json.dumps(vix, separators=(",", ":")), ex=KEY_TTL_SEC)
                stats["vix_written"] = 1
                stats["vix"] = vix["value"]

        try:
            self.r.xadd(STATUS_STREAM, {k: str(v) for k, v in {**stats, "ts_ms": int(now_ms)}.items()},
                        maxlen=5000, approximate=True)
        except Exception as e:
            log.debug("STATUS_STREAM_WRITE_FAILED %r", e)
        return stats


def main() -> None:
    import redis
    from app.angel_auth import login
    from app.config import REDIS_URL, load_symbols

    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    symbols = load_symbols()
    cfg = config_from_env()
    resolver = scripmaster_resolver(symbols, cfg)
    log.info("DERIVS_POLLER start symbols=%d poll=%.0fs window=%.0fs oi_min=%.2f%% px_min=%.2f%% "
             "roll_days=%d months=%d fut=%s vix=%s", len(symbols), POLL_SEC, cfg.window_sec,
             cfg.oi_chg_pct_min, cfg.price_chg_pct_min, cfg.roll_days, cfg.months, ENABLE_FUT, ENABLE_VIX)

    # One poller for the process lifetime (build-up history survives re-logins);
    # only its fetch function is swapped after a login.
    poller = DerivsPoller(r, None, symbols, resolver, cfg)
    need_login = True
    login_backoff = 10.0
    closed_logged = False
    while True:
        try:
            now = dt.datetime.now(IST)
            if not POLL_OFF_HOURS and not in_market_hours(now):
                if not closed_logged:
                    log.info("MARKET_CLOSED — idle, last values kept (DERIVS_POLL_OFF_HOURS=1 to poll anyway)")
                    closed_logged = True
                time.sleep(min(POLL_SEC, 60))
                continue
            closed_logged = False
            if need_login:
                _smart, auth_token, _feed = login()
                poller.fetch = make_rest_fetch(auth_token)
                need_login = False
                login_backoff = 10.0
            t0 = time.time()
            stats = poller.poll_once(int(t0 * 1000), now.date())
            log.info("CYCLE %s took=%.1fs", stats, time.time() - t0)
            time.sleep(max(1.0, POLL_SEC - (time.time() - t0)))
        except KeyboardInterrupt:
            log.info("stopped by user")
            return
        except AuthError as e:
            log.warning("AUTH_ERROR %s — re-login next cycle", e)
            need_login = True
            time.sleep(5)
        except Exception as e:
            # Login failure / network / anything else: keep last values, back off, never crash-loop.
            log.exception("CYCLE_ERROR %r — retry in %.0fs", e, login_backoff if need_login else POLL_SEC)
            time.sleep(login_backoff if need_login else POLL_SEC)
            if need_login:
                login_backoff = min(login_backoff * 2, 600.0)


if __name__ == "__main__":
    main()
