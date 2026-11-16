"""
run_greeks_regime.py
───────────────────────
Module 9 Greeks Regime — per-underlying 4-phase scoring matrix
(Accumulation / Markup / Distribution / Markdown) + Greeks Participation
Score. Pure logic: app/greeks_regime.py.

Reads (periodic, every GREEKS_REGIME_EVAL_SEC):
  md:greeks:phase:underlying:latest:{SYM}:CE / :PE   ATM delta/gamma/theta/vega/iv (run_greeks_analyzer.py)
  md:oi:latest:{TRADINGSYMBOL}                        open_interest of those ATM contracts (run_oi_analysis.py)
  md:oi:underlying:latest:{SYM}                       spot (fallback md:bidask:latest:{SYM} mid)

Emits:
  Stream : md:greeks:regime:signal
  Key    : md:greeks:regime:latest:{SYM}
     regime, score_{phase}, prob_{phase}, markdown_rule, accumulation_probability,
     breakout_readiness, trend_strength, momentum_score, premium_expansion,
     distribution_probability, exit_readiness, markdown_probability,
     gps_bullish, gps_bearish (Greeks Participation Score, 0..100, 50 neutral)

run_expected_move.py reads gps_* to publish `confidence_adjusted`.
"""

from __future__ import annotations

import json
import os
import time
from typing import Dict, Optional

import redis

from app.config import load_symbols
from app.greeks_regime import GreeksRegimeTracker, RegimeResult, RegimeSnapshot, SideGreeks
from app.logging_setup import setup_logger

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
GREEKS_PHASE_UNDERLYING_PREFIX = os.getenv("GREEKS_PHASE_UNDERLYING_PREFIX", "md:greeks:phase:underlying:latest:")
OI_LATEST_PREFIX = os.getenv("OI_LATEST_PREFIX", "md:oi:latest:")
OI_UNDERLYING_LATEST_PREFIX = os.getenv("OI_UNDERLYING_LATEST_PREFIX", "md:oi:underlying:latest:")
BIDASK_LATEST_PREFIX = os.getenv("BIDASK_LATEST_PREFIX", "md:bidask:latest:")

OUT_STREAM = os.getenv("STREAM_GREEKS_REGIME", "md:greeks:regime:signal")
OUT_MAXLEN = int(os.getenv("STREAM_MAXLEN_GREEKS_REGIME", "50000"))
LATEST_KEY_PREFIX = os.getenv("GREEKS_REGIME_LATEST_PREFIX", "md:greeks:regime:latest:")
LATEST_TTL_SEC = int(os.getenv("GREEKS_REGIME_LATEST_TTL_SEC", "3600"))

EVAL_SEC = float(os.getenv("GREEKS_REGIME_EVAL_SEC", "5"))
LOOKBACK_MS = int(float(os.getenv("GREEKS_REGIME_LOOKBACK_SEC", "300")) * 1000)
MIN_SPAN_MS = int(float(os.getenv("GREEKS_REGIME_MIN_SPAN_SEC", "30")) * 1000)
MAX_INPUT_AGE_MS = int(float(os.getenv("GREEKS_REGIME_MAX_INPUT_AGE_SEC", "120")) * 1000)

log = setup_logger("greeks_regime")


def _f(v) -> Optional[float]:
    try:
        if v is None or v == "":
            return None
        return float(v)
    except Exception:
        return None


def _load_json(r: redis.Redis, key: str) -> dict:
    try:
        raw = r.get(key)
        doc = json.loads(raw) if raw else None
        return doc if isinstance(doc, dict) else {}
    except Exception:
        return {}


def _fresh(doc: dict, now_ms: int) -> dict:
    ts = _f(doc.get("ts_ms"))
    if not doc or ts is None or now_ms - ts > MAX_INPUT_AGE_MS:
        return {}
    return doc


def side_greeks(r: redis.Redis, doc: dict, now_ms: int) -> SideGreeks:
    if not doc:
        return SideGreeks()
    tsym = str(doc.get("tradingsymbol") or "").strip().upper()
    oi = None
    if tsym:
        oi_doc = _fresh(_load_json(r, f"{OI_LATEST_PREFIX}{tsym}"), now_ms)
        oi = _f(oi_doc.get("open_interest"))
    return SideGreeks(
        tradingsymbol=tsym, delta=_f(doc.get("delta")), gamma=_f(doc.get("gamma")),
        theta=_f(doc.get("theta")), vega=_f(doc.get("vega")), iv=_f(doc.get("iv")), oi=oi,
    )


def build_snapshot(r: redis.Redis, sym: str, now_ms: int) -> Optional[RegimeSnapshot]:
    ce = _fresh(_load_json(r, f"{GREEKS_PHASE_UNDERLYING_PREFIX}{sym}:CE"), now_ms)
    pe = _fresh(_load_json(r, f"{GREEKS_PHASE_UNDERLYING_PREFIX}{sym}:PE"), now_ms)
    if not ce and not pe:
        return None
    spot = _f(_fresh(_load_json(r, f"{OI_UNDERLYING_LATEST_PREFIX}{sym}"), now_ms).get("spot"))
    if spot is None:
        spot = _f(_fresh(_load_json(r, f"{BIDASK_LATEST_PREFIX}{sym}"), now_ms).get("mid"))
    return RegimeSnapshot(ts_ms=now_ms, spot=spot, ce=side_greeks(r, ce, now_ms), pe=side_greeks(r, pe, now_ms))


def to_payload(sym: str, now_ms: int, res: RegimeResult) -> Dict[str, str]:
    def s(v) -> str:
        return "" if v is None else str(v)

    out = {
        "ts_ms": str(now_ms),
        "symbol": sym,
        "regime": res.regime,
        "markdown_rule": "1" if res.markdown_rule else "0",
        "accumulation_probability": s(res.accumulation_probability),
        "breakout_readiness": s(res.breakout_readiness),
        "trend_strength": s(res.trend_strength),
        "momentum_score": s(res.momentum_score),
        "premium_expansion": s(res.premium_expansion),
        "distribution_probability": s(res.distribution_probability),
        "exit_readiness": s(res.exit_readiness),
        "markdown_probability": s(res.markdown_probability),
        "gps_bullish": s(res.gps_bullish),
        "gps_bearish": s(res.gps_bearish),
        "features": json.dumps(res.features.to_dict(), separators=(",", ":")),
        "reason": res.reason,
    }
    for p, v in res.scores.items():
        out[f"score_{p.lower()}"] = s(v)
    for p, v in res.probabilities.items():
        out[f"prob_{p.lower()}"] = s(v)
    return out


def main() -> None:
    symbols = sorted(set(load_symbols()))
    r = redis.from_url(REDIS_URL, decode_responses=True)
    trackers: Dict[str, GreeksRegimeTracker] = {}
    last_regime: Dict[str, str] = {}
    log.info("START eval=%ss lookback_ms=%d -> %s + %s{SYM} symbols=%d",
             EVAL_SEC, LOOKBACK_MS, OUT_STREAM, LATEST_KEY_PREFIX, len(symbols))
    while True:
        now_ms = int(time.time() * 1000)
        for sym in symbols:
            try:
                snap = build_snapshot(r, sym, now_ms)
                if snap is None:
                    continue
                tr = trackers.setdefault(sym, GreeksRegimeTracker(LOOKBACK_MS, MIN_SPAN_MS))
                res = tr.update(snap)
                if res is None:
                    continue
                payload = to_payload(sym, now_ms, res)
                r.xadd(OUT_STREAM, payload, maxlen=OUT_MAXLEN, approximate=True)
                r.set(f"{LATEST_KEY_PREFIX}{sym}", json.dumps(payload, separators=(",", ":")), ex=LATEST_TTL_SEC)
                if last_regime.get(sym) != res.regime:
                    log.info("EMIT symbol=%s regime=%s scores=%s gps_bull=%s gps_bear=%s reason=%s",
                             sym, res.regime, res.scores, res.gps_bullish, res.gps_bearish, res.reason)
                last_regime[sym] = res.regime
            except Exception:
                log.exception("regime eval failed symbol=%s", sym)
        time.sleep(EVAL_SEC)


if __name__ == "__main__":
    main()
