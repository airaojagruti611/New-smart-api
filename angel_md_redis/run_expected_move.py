"""
run_expected_move.py
───────────────────────
Module 8 — Expected Move Calculator (Word spec: Expected Move Engine).

Reads live spot from md:ticks:eq plus already-published latest: keys:

  md:greeks:phase:underlying:latest:{SYM}:CE / :PE  (run_greeks_analyzer.py)
      -> ATM delta, gamma_pct / iv_pct (momentum multiplier), IV diagnostic
  md:bidask:latest:{tradingsymbol}                  (run_bidask_analyzer.py)
      -> atm_call_mid / atm_put_mid (diagnostic straddle only)
  md:imbalance:latest:{SYMBOL}                      (run_bidask_imbalance.py)
      -> bidask_score (final_score is already -1..+1)
  md:volume:latest                                  (run_volume_analyzer.py)
      -> volume_score (adapted from the string signal)
  md:oi:underlying:latest:{SYM}                      (run_oi_analysis.py)
      -> oi_score + the OI wall in the move's direction (strong_resistance_nearby):
         primary_resistance for a bullish score, primary_support for a bearish one
  md:indicator:score:latest:{SYM}                    (run_momentum_confirm.py)
      -> indicator_score (-2..+2 from Supertrend + EMA + pivot strength)

  md:vacuum:latest:{SYM}                            (run_vacuum_zone.py)
      -> vacuum_zone: vacuum_above for a bullish total score, vacuum_below
         for a bearish one (None when the doc is missing / stale -> flagged)
  md:greeks:regime:latest:{SYM}                     (run_greeks_regime.py)
      -> Greeks Participation Score for the move's direction ->
         `greeks_participation_score` + `confidence_adjusted` (raw
         `confidence` is unchanged; Trade Structuring prefers the adjusted one)

realized_volatility has no source and is passed as None.

Emits:
  Stream : md:expected_move:signal
  Key    : md:expected_move:latest:{SYMBOL}

Evaluated on a periodic cycle since it synthesizes several independently-
updating cached signals rather than reacting to a single stream.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import asdict
from typing import Dict, Optional

import redis

from app.config import load_symbols
from app.expected_move import (
    RESISTANCE_NEAR_PCT,
    calculate_total_score,
    classify_pct_trend,
    clip_bidask_score,
    combine_trend,
    compute_expected_move,
    iv_from_percent,
    GAMMA_TREND_UP_PCT,
    IV_TREND_UP_PCT,
    GAMMA_WINDOW_UP_PCT,
    IV_WINDOW_UP_PCT,
    TREND_WINDOW_SEC,
    GreeksTrendTracker,
    obstacle_is_nearby,
    normalize_oi_signal,
    normalize_volume_signal,
    pick_atm_delta,
)
from app.greeks_regime import adjust_confidence
from app.logging_setup import setup_logger
from app.vacuum_zone import vacuum_for_direction
from app.redis_store import ensure_group, load_json_or_none
from app.utils import safe_float

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
EQ_STREAM = os.getenv("STREAM_EQ", "md:ticks:eq")

GREEKS_PHASE_UNDERLYING_PREFIX = os.getenv("GREEKS_PHASE_UNDERLYING_PREFIX", "md:greeks:phase:underlying:latest:")
BIDASK_LATEST_PREFIX = os.getenv("BIDASK_LATEST_PREFIX", "md:bidask:latest:")
IMBALANCE_LATEST_PREFIX = os.getenv("IMBALANCE_LATEST_PREFIX", "md:imbalance:latest:")
VOLUME_LATEST_KEY = os.getenv("VOLUME_LATEST_KEY", "md:volume:latest")
OI_UNDERLYING_LATEST_PREFIX = os.getenv("OI_UNDERLYING_LATEST_PREFIX", "md:oi:underlying:latest:")
INDICATOR_SCORE_LATEST_PREFIX = os.getenv("INDICATOR_SCORE_LATEST_PREFIX", "md:indicator:score:latest:")
VACUUM_LATEST_PREFIX = os.getenv("VACUUM_LATEST_PREFIX", "md:vacuum:latest:")
VACUUM_MAX_AGE_MS = int(float(os.getenv("EXPECTED_MOVE_VACUUM_MAX_AGE_SEC", "300")) * 1000)
GREEKS_REGIME_LATEST_PREFIX = os.getenv("GREEKS_REGIME_LATEST_PREFIX", "md:greeks:regime:latest:")
GREEKS_REGIME_MAX_AGE_MS = int(float(os.getenv("EXPECTED_MOVE_REGIME_MAX_AGE_SEC", "120")) * 1000)

OUT_STREAM = os.getenv("STREAM_EXPECTED_MOVE", "md:expected_move:signal")
OUT_MAXLEN = int(os.getenv("STREAM_MAXLEN_EXPECTED_MOVE", "50000"))
LATEST_KEY_PREFIX = os.getenv("EXPECTED_MOVE_LATEST_PREFIX", "md:expected_move:latest:")

GROUP = os.getenv("EXPECTED_MOVE_GROUP", "expected-move")
CONSUMER = os.getenv("EXPECTED_MOVE_CONSUMER", "expected-move-1")

EVAL_INTERVAL_SEC = float(os.getenv("EXPECTED_MOVE_EVAL_INTERVAL_SEC", "5.0"))
LATEST_TTL_SEC = int(os.getenv("EXPECTED_MOVE_LATEST_TTL_SEC", "3600"))

HORIZON_MINUTES = float(os.getenv("EXPECTED_MOVE_HORIZON_MINUTES", "60"))
TRADING_MINUTES_PER_DAY = float(os.getenv("EXPECTED_MOVE_TRADING_MINUTES_PER_DAY", "375"))

log = setup_logger("expected_move")


def _load_volume_signal_for_symbol(r: redis.Redis, symbol: str) -> Optional[str]:
    """md:volume:latest is a multi-symbol blob; extract this symbol's signal string."""
    blob = load_json_or_none(r, VOLUME_LATEST_KEY)
    if not blob:
        return None
    entry = blob.get(symbol)
    if not isinstance(entry, dict):
        return None
    return entry.get("signal")


def _fresh_doc(doc: Optional[dict], now_ms: int, max_age_ms: int) -> Optional[dict]:
    if not doc:
        return None
    ts = safe_float(doc.get("ts_ms"))
    if ts is None or now_ms - ts > max_age_ms:
        return None
    return doc


def participation_for_direction(regime_doc: Optional[dict], direction: str) -> Optional[float]:
    """GPS for the Expected Move direction (STRONG_BULLISH/BULLISH -> gps_bullish, ...). Neutral -> None."""
    if not regime_doc:
        return None
    d = (direction or "").upper()
    if "BULL" in d:
        return safe_float(regime_doc.get("gps_bullish"))
    if "BEAR" in d:
        return safe_float(regime_doc.get("gps_bearish"))
    return None


def _payload_to_dict(result) -> Dict[str, str]:
    d = asdict(result)
    out: Dict[str, str] = {}
    for k, v in d.items():
        if k == "data_quality_flags":
            out[k] = json.dumps(v, separators=(",", ":"))
        elif v is None:
            out[k] = ""
        else:
            out[k] = str(v)
    return out


def main() -> None:
    symbols = set(load_symbols())
    r = redis.from_url(REDIS_URL, decode_responses=True)
    ensure_group(r, EQ_STREAM, GROUP)

    spot_by_sym: Dict[str, float] = {}
    next_eval = time.time() + EVAL_INTERVAL_SEC

    log.info(
        "START reading %s + greeks-phase/bidask/imbalance/volume/oi/indicator latest -> %s + %s{{SYMBOL}} "
        "(eval_interval=%ss spec_engine=score*multiplier*0.02 symbols=%d)",
        EQ_STREAM, OUT_STREAM, LATEST_KEY_PREFIX, EVAL_INTERVAL_SEC, len(symbols),
    )

    trend_window_sec = float(os.getenv("EM_TREND_WINDOW_SEC", str(TREND_WINDOW_SEC)))
    gamma_up_pct = float(os.getenv("EM_GAMMA_WINDOW_UP_PCT", str(GAMMA_WINDOW_UP_PCT)))
    iv_up_pct = float(os.getenv("EM_IV_WINDOW_UP_PCT", str(IV_WINDOW_UP_PCT)))
    trends = GreeksTrendTracker(window_sec=trend_window_sec)

    while True:
        resp = r.xreadgroup(
            groupname=GROUP,
            consumername=CONSUMER,
            streams={EQ_STREAM: ">"},
            count=2000,
            block=2000,
        )
        if resp:
            for stream, msgs in resp:
                ack_ids = []
                for msg_id, fields in msgs:
                    ack_ids.append(msg_id)
                    sym = str(fields.get("symbol") or "").strip().upper()
                    if not sym or sym not in symbols:
                        continue
                    ltp = safe_float(fields.get("ltp"))
                    if ltp:
                        spot_by_sym[sym] = ltp
                if ack_ids:
                    r.xack(EQ_STREAM, GROUP, *ack_ids)

        now = time.time()
        if now < next_eval:
            continue
        next_eval = now + EVAL_INTERVAL_SEC
        now_ms = int(now * 1000)

        for sym in symbols:
            spot = spot_by_sym.get(sym)
            if not spot:
                continue

            gp_ce = load_json_or_none(r, f"{GREEKS_PHASE_UNDERLYING_PREFIX}{sym}:CE") or {}
            gp_pe = load_json_or_none(r, f"{GREEKS_PHASE_UNDERLYING_PREFIX}{sym}:PE") or {}

            # Greeks-phase latest `iv` is PERCENT (Angel / joiner contract).
            # Convert by declared unit; implausible readings drop to None.
            iv_ce = iv_from_percent(safe_float(gp_ce.get("iv")))
            iv_pe = iv_from_percent(safe_float(gp_pe.get("iv")))
            iv_vals = [v for v in (iv_ce, iv_pe) if v is not None]
            implied_volatility = round(sum(iv_vals) / len(iv_vals), 6) if iv_vals else None

            # Windowed trend (15 min on the same ATM contract); tick-to-tick
            # gamma_pct / iv_pct only as a fallback until the window fills.
            win = {}
            for cp, gp in (("CE", gp_ce), ("PE", gp_pe)):
                key = f"{sym}:{cp}"
                trends.observe(key, str(gp.get("tradingsymbol") or "").strip().upper(), now,
                               safe_float(gp.get("gamma")), safe_float(gp.get("iv")))
                win[cp] = trends.window_pct(key, now)

            def _trend(cp: str, idx: int, field: str, win_up: float, tick_up: float):
                w = win[cp][idx]
                if w is not None:
                    return classify_pct_trend(w, win_up)
                gp = gp_ce if cp == "CE" else gp_pe
                return classify_pct_trend(safe_float(gp.get(field)), tick_up)

            gamma_trend = combine_trend(
                _trend("CE", 0, "gamma_pct", gamma_up_pct, GAMMA_TREND_UP_PCT),
                _trend("PE", 0, "gamma_pct", gamma_up_pct, GAMMA_TREND_UP_PCT),
            )
            iv_trend = combine_trend(
                _trend("CE", 1, "iv_pct", iv_up_pct, IV_TREND_UP_PCT),
                _trend("PE", 1, "iv_pct", iv_up_pct, IV_TREND_UP_PCT),
            )
            trend_source = "window" if any(v is not None for pair in win.values() for v in pair) else "tick"
            # gamma_pct/iv_pct of 0.0 is a real reading ("flat"), not missing.
            if gamma_trend is None and (gp_ce or gp_pe):
                if safe_float(gp_ce.get("gamma_pct")) is not None or safe_float(gp_pe.get("gamma_pct")) is not None:
                    gamma_trend = "flat"
            if iv_trend is None and (gp_ce or gp_pe):
                if safe_float(gp_ce.get("iv_pct")) is not None or safe_float(gp_pe.get("iv_pct")) is not None:
                    iv_trend = "flat"

            delta = pick_atm_delta(safe_float(gp_ce.get("delta")), safe_float(gp_pe.get("delta")))

            atm_call_mid = None
            atm_put_mid = None
            tsym_ce = str(gp_ce.get("tradingsymbol") or "").strip().upper()
            tsym_pe = str(gp_pe.get("tradingsymbol") or "").strip().upper()
            if tsym_ce:
                ba_ce = load_json_or_none(r, f"{BIDASK_LATEST_PREFIX}{tsym_ce}") or {}
                atm_call_mid = safe_float(ba_ce.get("mid"))
            if tsym_pe:
                ba_pe = load_json_or_none(r, f"{BIDASK_LATEST_PREFIX}{tsym_pe}") or {}
                atm_put_mid = safe_float(ba_pe.get("mid"))

            imb_doc = load_json_or_none(r, f"{IMBALANCE_LATEST_PREFIX}{sym}") or {}
            bidask_score = clip_bidask_score(safe_float(imb_doc.get("final_score")))

            volume_signal = _load_volume_signal_for_symbol(r, sym)
            volume_score = normalize_volume_signal(volume_signal) if volume_signal is not None else None

            oi_doc = load_json_or_none(r, f"{OI_UNDERLYING_LATEST_PREFIX}{sym}")
            oi_score = None
            if oi_doc:
                oi_positioning = oi_doc.get("positioning")
                oi_score = normalize_oi_signal(oi_positioning) if oi_positioning is not None else None

            ind_doc = load_json_or_none(r, f"{INDICATOR_SCORE_LATEST_PREFIX}{sym}") or {}
            indicator_score = safe_float(ind_doc.get("score"))

            # Obstacle in the move's direction: call wall above (bullish) /
            # put wall below (bearish).
            strong_resistance_nearby: Optional[bool] = None
            if oi_doc:
                pre_total = calculate_total_score(indicator_score, volume_score, bidask_score, oi_score)
                nearby = obstacle_is_nearby(
                    spot, pre_total,
                    safe_float(oi_doc.get("primary_resistance")),
                    safe_float(oi_doc.get("primary_support")),
                    RESISTANCE_NEAR_PCT,
                )
                strong_resistance_nearby = False if nearby is None else nearby
            realized_volatility = None
            vac_doc = _fresh_doc(load_json_or_none(r, f"{VACUUM_LATEST_PREFIX}{sym}"), now_ms, VACUUM_MAX_AGE_MS)
            vacuum_zone = vacuum_for_direction(
                vac_doc, calculate_total_score(indicator_score, volume_score, bidask_score, oi_score)
            )

            result = compute_expected_move(
                spot_price=spot,
                implied_volatility=implied_volatility,
                horizon_minutes=HORIZON_MINUTES,
                atm_call_mid=atm_call_mid,
                atm_put_mid=atm_put_mid,
                realized_volatility=realized_volatility,
                indicator_score=indicator_score,
                volume_score=volume_score,
                bidask_score=bidask_score,
                oi_score=oi_score,
                gamma_trend=gamma_trend,
                iv_trend=iv_trend,
                delta=delta,
                vacuum_zone=vacuum_zone,
                strong_resistance_nearby=strong_resistance_nearby,
                trading_minutes_per_day=TRADING_MINUTES_PER_DAY,
            )

            log.debug(
                "LOGIC symbol=%s spot=%s ind=%s vol=%s ba=%s oi=%s gamma=%s iv_tr=%s delta=%s res=%s "
                "-> pct=%s move=%s target=%s conf=%s dir=%s(%.4f) mult=%s quality=%s flags=%s",
                sym, spot, indicator_score, volume_score, bidask_score, oi_score,
                gamma_trend, iv_trend, delta, strong_resistance_nearby,
                result.expected_move_pct, result.expected_move, result.target_price,
                result.confidence, result.direction, result.direction_score,
                result.multiplier, result.move_quality, result.data_quality_flags,
            )

            payload = _payload_to_dict(result)
            payload["ts_ms"] = str(now_ms)
            payload["symbol"] = sym
            payload["trend_source"] = trend_source
            payload["gamma_window_pct_ce"] = "" if win["CE"][0] is None else str(win["CE"][0])
            payload["gamma_window_pct_pe"] = "" if win["PE"][0] is None else str(win["PE"][0])
            payload["iv_window_pct_ce"] = "" if win["CE"][1] is None else str(win["CE"][1])
            payload["iv_window_pct_pe"] = "" if win["PE"][1] is None else str(win["PE"][1])
            regime_doc = _fresh_doc(
                load_json_or_none(r, f"{GREEKS_REGIME_LATEST_PREFIX}{sym}"), now_ms, GREEKS_REGIME_MAX_AGE_MS
            )
            gps = participation_for_direction(regime_doc, result.direction)
            payload["greeks_participation_score"] = "" if gps is None else str(gps)
            payload["greeks_regime"] = str((regime_doc or {}).get("regime") or "")
            payload["confidence_adjusted"] = str(adjust_confidence(result.confidence, gps))

            r.xadd(OUT_STREAM, payload, maxlen=OUT_MAXLEN, approximate=True)
            r.set(
                f"{LATEST_KEY_PREFIX}{sym}",
                json.dumps(payload, separators=(",", ":")),
                ex=LATEST_TTL_SEC,
            )

            if result.expected_move is not None:
                log.info(
                    "EMIT symbol=%s direction=%s pct=%.4f move=%.2f target=%.2f conf=%s quality=%s",
                    sym, result.direction, result.expected_move_pct,
                    result.expected_move, result.target_price or 0.0,
                    result.confidence, result.move_quality,
                )


if __name__ == "__main__":
    main()
