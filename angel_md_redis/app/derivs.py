"""
Pure logic for the derivatives REST poller (run_derivs_poller.py).

Two feeds, both from Angel getMarketData (REST /market/v1/quote, FULL mode):

  md:oi:futures:latest:{SYM}   underlying build-up from stock/index futures
                               (price change x OI change)
  md:vix:latest                India VIX {"value","ltp","vix","ts_ms",...}

Futures are polled over REST, never over the WebSocket: the WS token budget is
spent on ~20 stocks x +/-10 strikes.

Build-up is classified on a rolling window (default 5 min) so a single 60 s
OI tick does not flip it. OI is summed across the primary (near) and the next
contract month, which keeps the classification neutral to month-end rollover
(near-month OI falling while next-month OI rises is a roll, not unwinding).
Price is the primary contract's LTP.

Nothing here touches the network or Redis.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from .scripmaster import parse_expiry

LONG_BUILDUP = "LONG_BUILDUP"
SHORT_BUILDUP = "SHORT_BUILDUP"
SHORT_COVERING = "SHORT_COVERING"
LONG_UNWINDING = "LONG_UNWINDING"
NEUTRAL = "NEUTRAL"

VIX_EXCHANGE = "NSE"
VIX_TOKEN = "99926017"          # ScripMaster: symbol "India VIX", name "INDIA VIX", AMXIDX, NSE
MAX_TOKENS_PER_REQUEST = 50     # getMarketData bulk limit

FUT_TYPES = ("FUTSTK", "FUTIDX")


@dataclass
class DerivsConfig:
    oi_chg_pct_min: float = 0.5          # |OI change %| below this = flat OI
    price_chg_pct_min: float = 0.05      # |price change %| below this = flat price
    window_sec: float = 300.0            # build-up lookback
    roll_days: int = 3                   # primary = first expiry at least this many days out
    months: int = 2                      # contract months summed for OI (primary + next)


@dataclass
class FutContract:
    symbol: str
    tradingsymbol: str
    token: str
    expiry: dt.date
    exchange: str = "NFO"


@dataclass
class FutSet:
    """Contracts for one underlying; contracts[0] is the primary (price source)."""
    symbol: str
    contracts: List[FutContract] = field(default_factory=list)

    @property
    def primary(self) -> FutContract:
        return self.contracts[0]


# ── Contract resolution ────────────────────────────────────────────────

def resolve_futures(rows: Iterable[dict], symbols: Sequence[str], today: dt.date,
                    roll_days: int = 3, months: int = 2) -> Dict[str, FutSet]:
    """
    Near-month futures (+ following months) per symbol from ScripMaster rows.

    rows: raw ScripMaster dicts (token, symbol, name, expiry, instrumenttype, exch_seg).
    Only NFO FUTSTK / FUTIDX rows whose `name` equals the symbol exactly
    (LT != LTF). Expired contracts are dropped. The primary contract is the
    first expiry >= today + roll_days; if none qualifies (should not happen)
    the nearest live one is used. Contracts expiring before the primary are
    excluded from the OI sum too, so a roll is a clean switch.
    """
    want = {str(s).strip().upper() for s in symbols if str(s).strip()}
    by_sym: Dict[str, List[FutContract]] = {}
    for r in rows:
        if str(r.get("exch_seg") or "").upper() != "NFO":
            continue
        if str(r.get("instrumenttype") or "").upper() not in FUT_TYPES:
            continue
        name = str(r.get("name") or "").strip().upper()
        if name not in want:
            continue
        exp = r.get("expiry_date") if isinstance(r.get("expiry_date"), dt.date) else parse_expiry(r.get("expiry"))
        if exp is None or exp < today:
            continue
        by_sym.setdefault(name, []).append(FutContract(
            symbol=name, tradingsymbol=str(r.get("symbol") or ""), token=str(r.get("token") or ""),
            expiry=exp, exchange="NFO"))
    out: Dict[str, FutSet] = {}
    for sym, cs in by_sym.items():
        cs = sorted({c.token: c for c in cs if c.token}.values(), key=lambda c: c.expiry)
        if not cs:
            continue
        start = next((i for i, c in enumerate(cs) if (c.expiry - today).days >= max(0, roll_days)), 0)
        out[sym] = FutSet(symbol=sym, contracts=cs[start:start + max(1, months)])
    return out


# ── Request batching ───────────────────────────────────────────────────

def batch_exchange_tokens(pairs: Sequence[Tuple[str, str]],
                          max_per_request: int = MAX_TOKENS_PER_REQUEST) -> List[Dict[str, List[str]]]:
    """[(exchange, token), ...] -> getMarketData `exchangeTokens` dicts with <= max tokens each."""
    seen, flat = set(), []
    for ex, tok in pairs:
        k = (str(ex).upper(), str(tok))
        if k[1] and k not in seen:
            seen.add(k)
            flat.append(k)
    n = max(1, int(max_per_request))
    out = []
    for i in range(0, len(flat), n):
        d: Dict[str, List[str]] = {}
        for ex, tok in flat[i:i + n]:
            d.setdefault(ex, []).append(tok)
        out.append(d)
    return out


def _f(x) -> Optional[float]:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v else None


def parse_quotes(body: Optional[dict]) -> Dict[Tuple[str, str], dict]:
    """getMarketData response -> {(exchange, token): row} from data.fetched."""
    data = (body or {}).get("data") if isinstance(body, dict) else None
    fetched = (data or {}).get("fetched") if isinstance(data, dict) else None
    out = {}
    for row in fetched or []:
        if not isinstance(row, dict):
            continue
        ex = str(row.get("exchange") or "").upper()
        tok = str(row.get("symbolToken") or row.get("symboltoken") or "")
        if ex and tok:
            out[(ex, tok)] = row
    return out


def unfetched(body: Optional[dict]) -> list:
    data = (body or {}).get("data") if isinstance(body, dict) else None
    return list((data or {}).get("unfetched") or []) if isinstance(data, dict) else []


# ── Classification ─────────────────────────────────────────────────────

def pct(cur: Optional[float], prev: Optional[float]) -> Optional[float]:
    if cur is None or prev is None or prev == 0:
        return None
    return round((cur - prev) / abs(prev) * 100.0, 4)


def classify(price_chg_pct: Optional[float], oi_chg_pct: Optional[float],
             price_min: float, oi_min: float) -> str:
    """Price x OI quadrant. Either move under its threshold (or unknown) -> NEUTRAL."""
    if price_chg_pct is None or oi_chg_pct is None:
        return NEUTRAL
    p_up, p_dn = price_chg_pct >= price_min, price_chg_pct <= -price_min
    o_up, o_dn = oi_chg_pct >= oi_min, oi_chg_pct <= -oi_min
    if p_up and o_up:
        return LONG_BUILDUP
    if p_dn and o_up:
        return SHORT_BUILDUP
    if p_up and o_dn:
        return SHORT_COVERING
    if p_dn and o_dn:
        return LONG_UNWINDING
    return NEUTRAL


@dataclass
class Snap:
    ts_ms: int
    price: float
    oi: float


@dataclass
class SymState:
    """Per-underlying memory kept by the poller between cycles."""
    day: str = ""                       # YYYY-MM-DD (IST) of the baselines
    key: str = ""                       # contract-set id; a change (roll) resets history
    price_day_open: Optional[float] = None
    oi_day_open: Optional[float] = None
    history: List[Snap] = field(default_factory=list)


def contract_key(fs: FutSet) -> str:
    return ",".join(c.token for c in fs.contracts)


def futures_observation(fs: FutSet, quotes: Dict[Tuple[str, str], dict]) -> Optional[dict]:
    """Price/OI for one underlying from parsed quotes; None when the primary has no LTP."""
    p = quotes.get((fs.primary.exchange, fs.primary.token))
    ltp = _f((p or {}).get("ltp"))
    if not p or ltp is None or ltp <= 0:
        return None
    oi_total, oi_seen, legs = 0.0, 0, []
    for c in fs.contracts:
        q = quotes.get((c.exchange, c.token))
        oi = _f((q or {}).get("opnInterest"))
        if oi is not None:
            oi_total += oi
            oi_seen += 1
        legs.append({"tradingsymbol": c.tradingsymbol, "token": c.token, "expiry": c.expiry.isoformat(),
                     "oi": oi, "ltp": _f((q or {}).get("ltp"))})
    if oi_seen == 0:
        return None
    return {
        "ltp": ltp,
        "oi": oi_total,
        "oi_primary": _f(p.get("opnInterest")),
        "prev_close": _f(p.get("close")),
        "day_open_px": _f(p.get("open")),
        "volume": _f(p.get("tradeVolume")),
        "exch_feed_time": str(p.get("exchFeedTime") or ""),
        "legs": legs,
        "legs_missing_oi": len(fs.contracts) - oi_seen,
    }


def _window_ref(history: List[Snap], now_ms: int, window_ms: int) -> Optional[Snap]:
    """Newest snapshot at least window_ms old; else the oldest one (partial window)."""
    older = [s for s in history if now_ms - s.ts_ms >= window_ms]
    if older:
        return older[-1]
    return history[0] if history else None


def update_and_build(sym: str, fs: FutSet, obs: dict, st: SymState, now_ms: int, day: str,
                     cfg: DerivsConfig) -> dict:
    """
    Fold one observation into SymState and return the md:oi:futures:latest payload.

    buildup_type   — rolling window (cfg.window_sec) classification; what the exit
                     engine reads.
    interval_*     — vs the previous poll.
    day_*          — price vs previous close, OI vs the first OI seen today.
    """
    key = contract_key(fs)
    if st.day != day:
        # New session: baselines from this observation.
        st.day, st.key, st.history = day, key, []
        st.price_day_open = obs.get("day_open_px") or obs["ltp"]
        st.oi_day_open = obs["oi"]
    elif st.key != key:
        # Contract roll mid-session: OI of a different contract set is not comparable.
        st.key, st.history = key, []
        st.oi_day_open = obs["oi"]
        if st.price_day_open is None:
            st.price_day_open = obs.get("day_open_px") or obs["ltp"]
    price, oi = obs["ltp"], obs["oi"]
    prev = st.history[-1] if st.history else None
    window_ms = int(cfg.window_sec * 1000)
    ref = _window_ref(st.history, now_ms, window_ms)

    i_px, i_oi = (pct(price, prev.price), pct(oi, prev.oi)) if prev else (None, None)
    w_px, w_oi = (pct(price, ref.price), pct(oi, ref.oi)) if ref else (None, None)
    d_px = pct(price, obs.get("prev_close"))
    d_oi = pct(oi, st.oi_day_open)

    st.history.append(Snap(now_ms, price, oi))
    # Keep just enough history for one window plus slack.
    st.history = [s for s in st.history if now_ms - s.ts_ms <= window_ms * 2] or st.history[-1:]

    pmin, omin = cfg.price_chg_pct_min, cfg.oi_chg_pct_min
    return {
        "symbol": sym,
        "ts_ms": int(now_ms),
        "day": day,
        "contract_key": key,
        "buildup_type": classify(w_px, w_oi, pmin, omin),
        "basis": "WINDOW",
        "window_sec": int(cfg.window_sec),
        "window_span_sec": round((now_ms - ref.ts_ms) / 1000.0, 1) if ref else 0.0,
        "price_change_pct": w_px,
        "oi_change_pct": w_oi,
        "interval_buildup_type": classify(i_px, i_oi, pmin, omin),
        "interval_price_change_pct": i_px,
        "interval_oi_change_pct": i_oi,
        "oi_prev": prev.oi if prev else None,
        "oi_change": round(oi - prev.oi, 2) if prev else None,
        "day_buildup_type": classify(d_px, d_oi, pmin, omin),
        "day_price_change_pct": d_px,
        "day_oi_change_pct": d_oi,
        "oi_day_open": st.oi_day_open,
        "oi_change_day": round(oi - st.oi_day_open, 2) if st.oi_day_open is not None else None,
        "price_day_open": st.price_day_open,
        "ltp": price,
        "prev_close": obs.get("prev_close"),
        "oi": oi,
        "oi_primary": obs.get("oi_primary"),
        "volume": obs.get("volume"),
        "tradingsymbol": fs.primary.tradingsymbol,
        "token": fs.primary.token,
        "expiry": fs.primary.expiry.isoformat(),
        "legs": obs.get("legs") or [],
        "legs_missing_oi": obs.get("legs_missing_oi", 0),
        "exch_feed_time": obs.get("exch_feed_time") or "",
        "thresholds": {"price_chg_pct_min": pmin, "oi_chg_pct_min": omin},
        "source": "REST_QUOTE_FULL",
    }


def restore_state(doc: Optional[dict], day: str) -> SymState:
    """Rebuild day baselines from a previously published payload (worker restart)."""
    st = SymState()
    if not isinstance(doc, dict) or str(doc.get("day") or "") != day:
        return st
    st.day = day
    st.key = str(doc.get("contract_key") or "")
    st.price_day_open = _f(doc.get("price_day_open"))
    st.oi_day_open = _f(doc.get("oi_day_open"))
    return st


def feed_date(exch_feed_time: Any) -> Optional[dt.date]:
    """Date of an Angel exchFeedTime ("17-Nov-2026 14:30:05"); None when unparseable."""
    s = str(exch_feed_time or "").strip()
    for fmt in ("%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M", "%Y-%m-%d %H:%M:%S", "%d-%b-%Y"):
        try:
            return dt.datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def is_stale_feed(exch_feed_time: Any, today: dt.date) -> bool:
    """True only when exchFeedTime parses to a day other than today (holiday / closed session)."""
    d = feed_date(exch_feed_time)
    return d is not None and d != today


def vix_payload(row: Optional[dict], now_ms: int) -> Optional[dict]:
    """md:vix:latest doc from the India VIX quote row; None when there is no usable LTP."""
    ltp = _f((row or {}).get("ltp"))
    if ltp is None or ltp <= 0:
        return None
    prev = _f(row.get("close"))
    return {
        "value": ltp,
        "ltp": ltp,
        "vix": ltp,
        "ts_ms": int(now_ms),
        "prev_close": prev,
        "change_pct": pct(ltp, prev),
        "open": _f(row.get("open")),
        "high": _f(row.get("high")),
        "low": _f(row.get("low")),
        "exch_feed_time": str(row.get("exchFeedTime") or ""),
        "symbol": "INDIA VIX",
        "token": VIX_TOKEN,
        "source": "REST_QUOTE_FULL",
    }
