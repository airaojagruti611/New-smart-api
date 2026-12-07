"""
run_strike_intel.py
───────────────────
Module 10 — Strike Intelligence Engine (SIE) Redis wiring (DECISION.md D2/D3).

Consumes md:entry:trigger BUY signals (in parallel with legacy
run_strike_select.py, which keeps running) and ranks the trade-side chain
ATM ± SIE_STRIKES_AROUND using already-published latest: keys:

  md:greeks:phase:latest:{TSYM}      delta/gamma/theta/vega/iv (+ greeks_source)
  md:bidask:latest:{TSYM}            mid premium, spread_pct, depth
  md:liquidity:score:latest:{TSYM}   liquidity_score, liquidity_band, lot_size
  md:expected_move:latest:{SYMBOL}   final_expected_move, direction, iv_trend, confidence(_adjusted),
                                     expected_move_pct (signed) -> structuring gate
  md:oi:latest:{TSYM}                buildup_type (fresh <= SIE_OI_MAX_AGE_SEC) -> OI trend bonus

Greeks Participation Score (Module 9 refinement): with SIE_USE_GPS_CONFIDENCE=1 (default) the
published `em_confidence` is Module 8's `confidence_adjusted` (raw confidence scaled +/-20 % by
the Greeks Participation Score), so Probability and ICARE see the Greeks-adjusted number.
`em_confidence_raw`, `greeks_participation_score`, `greeks_regime` are published alongside.

Holding time (theta risk + Greeks projection + the journal's time stop via ICARE) is per trade:
SIE_HOLD_MINUTES_<PHASE> (STRONG_TREND / NORMAL_TREND / HIGH_VOLATILITY / EXPIRY_DAY, each
defaulting to SIE_HOLD_MINUTES = 60), capped at the minutes left before JOURNAL_EOD_HHMM (15:20).

Gates on the best strike (app/strike_intel.gate_checks), off | shadow | enforce:
  SIE_SCORE_GATE_MODE (default shadow) + SIE_MIN_TOP_SCORE (default 90, the brief's bar)
  SIE_STRUCT_MODE     (default shadow) Trade Structuring filters (TRADE_STRUCT_* thresholds)
  shadow -> payload gate_shadow lists what WOULD block; enforce -> status SKIP reason gate:...

Chain membership + expiry come from ScripMaster (same as strike_select).

Emits:
  Stream : md:strike:intel
  Key    : md:strike:intel:latest:{SYMBOL}

The payload echoes the entry-trigger context so the Probability runner
(P3) has everything for one decision in one message.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import time
from dataclasses import replace
from typing import Dict, Optional

import redis

from app.config import GREEKS_DIVIDEND_YIELD, RISK_FREE_RATE, load_symbols
from app.expected_move import iv_from_percent  # greeks-phase `iv` is PERCENT
from app.freshness import env_ms, is_fresh_ts, stream_id_ms, ts_field_ms
from app.logging_setup import setup_logger
from app.option_pricing import IST, time_to_expiry_years
from app.probability_engine import normalize_side
from app.scripmaster import build_atm_option_tokens, load_scripmaster
from app.strike_intel import (DELTA_BANDS, SIEConfig, SIEContext, SIEResult, StrikeCandidate, classify_market_phase,
                              plan_hold_minutes, rank_strikes, select_window)
from app.trade_structuring import StructConfig
from app.learning_keys import LEARNING_STATS_KEY
from app.redis_store import ensure_group, load_json_dict
from app.utils import safe_float


REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

IN_STREAM = os.getenv("STREAM_ENTRY_TRIGGER", "md:entry:trigger")
OUT_STREAM = os.getenv("STREAM_STRIKE_INTEL", "md:strike:intel")
OUT_MAXLEN = int(os.getenv("STREAM_MAXLEN_STRIKE_INTEL", "200000"))
LATEST_KEY_PREFIX = os.getenv("STRIKE_INTEL_LATEST_PREFIX", "md:strike:intel:latest:")

GREEKS_PREFIX = os.getenv("GREEKS_PHASE_LATEST_PREFIX", "md:greeks:phase:latest:")
BIDASK_PREFIX = os.getenv("BIDASK_LATEST_PREFIX", "md:bidask:latest:")
LIQUIDITY_PREFIX = os.getenv("LIQUIDITY_SCORE_LATEST_PREFIX", "md:liquidity:score:latest:")
EXPECTED_MOVE_PREFIX = os.getenv("EXPECTED_MOVE_LATEST_PREFIX", "md:expected_move:latest:")
OI_PREFIX = os.getenv("OI_LATEST_PREFIX", "md:oi:latest:")
OI_MAX_AGE_MS = env_ms("SIE_OI_MAX_AGE_SEC", 300)
OI_TREND_BONUS = float(os.getenv("SIE_OI_TREND_BONUS", "5"))
MIN_TOP_SCORE = float(os.getenv("SIE_MIN_TOP_SCORE", "90"))
SCORE_GATE_MODE = os.getenv("SIE_SCORE_GATE_MODE", "shadow").strip().lower()
STRUCT_MODE = os.getenv("SIE_STRUCT_MODE", "shadow").strip().lower()
USE_GPS_CONFIDENCE = os.getenv("SIE_USE_GPS_CONFIDENCE", "1") == "1"

GROUP = os.getenv("STRIKE_INTEL_GROUP", "strike-intel")
CONSUMER = os.getenv("STRIKE_INTEL_CONSUMER", "strike-intel-1")

STRIKES_AROUND = int(os.getenv("SIE_STRIKES_AROUND", "5"))
HOLD_MINUTES = float(os.getenv("SIE_HOLD_MINUTES", "60"))
HOLD_BY_PHASE = {ph: float(os.getenv(f"SIE_HOLD_MINUTES_{ph}", str(HOLD_MINUTES))) for ph in DELTA_BANDS}
EOD_HHMM = os.getenv("JOURNAL_EOD_HHMM", "15:20")
MIN_LIQUIDITY = float(os.getenv("SIE_MIN_LIQUIDITY", "70"))
MAX_SPREAD_PCT = float(os.getenv("SIE_MAX_SPREAD_PCT", "3.0"))
TOP_N = int(os.getenv("SIE_TOP_N", "3"))
COOLDOWN_MS = int(os.getenv("STRIKE_INTEL_COOLDOWN_MS", "60000"))
# The group starts at "0": a backlog of md:entry:trigger must not become new
# strike picks. Same limit as entry_trigger (ENTRY_MAX_SIGNAL_AGE_SEC).
MAX_SIGNAL_AGE_MS = env_ms("STRIKE_INTEL_MAX_SIGNAL_AGE_SEC", 120)

# Adaptive Learning (15% history term, only for buckets with >= LEARN_MIN_SAMPLES trades).
REGIME_LATEST_KEY = os.getenv("REGIME_LATEST_KEY", "md:regime:latest")
SIE_USE_LEARNING = os.getenv("SIE_USE_LEARNING", "1") == "1"
LEARN_MIN_SAMPLES = int(os.getenv("SIE_LEARN_MIN_SAMPLES", "30"))
LEARN_CACHE_SEC = float(os.getenv("SIE_LEARN_CACHE_SEC", "30"))

# Entry-trigger fields echoed downstream for the Probability runner.
ECHO_FIELDS = (
    "signal", "strength", "level", "price", "bar_ts_ms", "aligned", "htf_bias",
    "st_bias", "ema_state", "volume_signal", "volume_surge", "oi_positioning",
    "oi_target_strike", "buy_pct", "sell_pct",
)

log = setup_logger("strike_intel")


def trigger_origin_ms(msg_id, fields: dict) -> Optional[int]:
    """Origin time of an entry trigger: the earlier of its stream-id ms and the
    break bar's ``bar_ts_ms``. Published downstream as ``signal_ts_ms`` so
    probability / ranking / ICARE / executor age the chain from the break."""
    times = [t for t in (stream_id_ms(msg_id), ts_field_ms(fields, "bar_ts_ms"),
                         ts_field_ms(fields, "signal_ts_ms")) if t]
    return min(times) if times else None


def trigger_is_stale(msg_id, fields: dict, now_ms: int, max_age_ms: int = MAX_SIGNAL_AGE_MS) -> bool:
    """Unknown origin fails closed; ``max_age_ms <= 0`` disables the check."""
    if max_age_ms <= 0:
        return False
    return not is_fresh_ts(trigger_origin_ms(msg_id, fields), now_ms, max_age_ms)


def _s(v) -> str:
    return "" if v is None else str(v)


def build_lot_sizes(df) -> Dict[str, float]:
    """tradingsymbol -> lot size for NFO options (fallback when liquidity has none)."""
    d = df[(df["exch_seg"] == "NFO") & (df["instrumenttype"].str.contains("OPT", na=False))]
    out: Dict[str, float] = {}
    for sym, lot in zip(d["symbol"], d["lotsize"]):
        v = safe_float(lot)
        if v and v > 0:
            out[str(sym)] = v
    return out


def trend_aligned(fields: dict, side: str) -> Optional[bool]:
    want = "CALL" if side == "CE" else "PUT"
    htf = str(fields.get("htf_bias") or "").strip().upper()
    st = str(fields.get("st_bias") or "").strip().upper()
    if not htf or not st:
        return None
    return htf == want and st == want


def oi_buildup(r: redis.Redis, tsym: str, now_ms: Optional[int] = None) -> str:
    """buildup_type of the contract from run_oi_analysis, "" when missing or stale."""
    doc = load_json_dict(r, f"{OI_PREFIX}{tsym}")
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    if not doc or not is_fresh_ts(int(safe_float(doc.get("ts_ms")) or 0) or None, now_ms, OI_MAX_AGE_MS):
        return ""
    return str(doc.get("buildup_type") or "").upper()


def minutes_to_eod(now: dt.datetime, eod_hhmm: str = EOD_HHMM) -> float:
    hh, mm = (int(x) for x in eod_hhmm.split(":"))
    return (now.replace(hour=hh, minute=mm, second=0, microsecond=0) - now).total_seconds() / 60.0


def with_planned_hold(ctx: SIEContext, now: dt.datetime) -> SIEContext:
    phase, _band = classify_market_phase(ctx)
    return replace(ctx, hold_minutes=plan_hold_minutes(phase, HOLD_BY_PHASE, HOLD_MINUTES, minutes_to_eod(now)))


def em_confidence(em: dict, use_gps: Optional[bool] = None) -> Optional[float]:
    """Greeks-adjusted EM confidence when published (and enabled), else the raw one."""
    use_gps = USE_GPS_CONFIDENCE if use_gps is None else use_gps
    c = safe_float(em.get("confidence_adjusted")) if use_gps else None
    return c if c is not None else safe_float(em.get("confidence"))


def sie_config() -> SIEConfig:
    return SIEConfig(min_liquidity=MIN_LIQUIDITY, max_spread_pct=MAX_SPREAD_PCT, top_n=TOP_N,
                     oi_trend_bonus=OI_TREND_BONUS, min_top_score=MIN_TOP_SCORE,
                     score_gate_mode=SCORE_GATE_MODE, struct_mode=STRUCT_MODE, struct=StructConfig.from_env())


def load_candidate(r: redis.Redis, contract: dict, lot_sizes: Dict[str, float],
                   now_ms: Optional[int] = None) -> StrikeCandidate:
    tsym = str(contract.get("tradingsymbol") or "")
    g = load_json_dict(r, f"{GREEKS_PREFIX}{tsym}")
    b = load_json_dict(r, f"{BIDASK_PREFIX}{tsym}")
    lq = load_json_dict(r, f"{LIQUIDITY_PREFIX}{tsym}")

    mid = safe_float(b.get("mid"))
    oi = safe_float(lq.get("oi"))
    vol_oi = safe_float(lq.get("vol_oi"))
    volume = vol_oi * oi if vol_oi is not None and oi else None
    return StrikeCandidate(
        tradingsymbol=tsym,
        strike=float(contract.get("strike") or 0.0),
        cp=str(contract.get("cp") or "").upper(),
        token=str(contract.get("token") or ""),
        premium=mid if mid and mid > 0 else None,
        bid=safe_float(b.get("bid")),
        ask=safe_float(b.get("ask")),
        spread_pct=safe_float(b.get("spread_pct")) if mid else None,
        depth=safe_float(b.get("depth")),
        delta=safe_float(g.get("delta")),
        gamma=safe_float(g.get("gamma")),
        theta_per_day=safe_float(g.get("theta")),
        vega_per_point=safe_float(g.get("vega")),
        iv=iv_from_percent(safe_float(g.get("iv"))),
        greeks_source=str(g.get("greeks_source") or ""),
        liquidity_score=safe_float(lq.get("liquidity_score")),
        liquidity_band=str(lq.get("liquidity_band") or ""),
        lot_size=safe_float(lq.get("lot_size")) or lot_sizes.get(tsym),
        oi=oi,
        volume=volume,
        oi_buildup=oi_buildup(r, tsym, now_ms),
    )


def build_payload(res: SIEResult, fields: dict, expiry: str, now_ms: int, em_doc: dict) -> Dict[str, str]:
    best = res.best
    proj = best.projection if best else None
    payload = {
        "ts_ms": str(now_ms),
        "symbol": res.symbol,
        "status": res.status,
        "reason": res.reason,
        "side": res.side,
        "spot": _s(res.spot),
        "expiry": expiry,
        "market_phase": res.market_phase,
        "delta_band": f"{res.delta_band[0]:.2f}-{res.delta_band[1]:.2f}",
        "choppy": "1" if res.choppy else "0",
        "expected_move": _s(res.expected_move),
        "em_direction": str(em_doc.get("direction") or ""),
        "em_direction_score": str(em_doc.get("direction_score") or ""),
        "em_confidence": str((em_doc.get("confidence_adjusted")
                              if USE_GPS_CONFIDENCE and safe_float(em_doc.get("confidence_adjusted")) is not None
                              else em_doc.get("confidence")) or ""),
        "em_confidence_raw": str(em_doc.get("confidence") or ""),
        "greeks_participation_score": str(em_doc.get("greeks_participation_score") or ""),
        "greeks_regime": str(em_doc.get("greeks_regime") or ""),
        "em_conflict": "1" if res.em_conflict else "0",
        "lower_range": _s(res.lower_range),
        "upper_range": _s(res.upper_range),
        "hold_minutes": _s(res.hold_minutes),
        "candidates": str(len(res.ranked)),
        "rejected": str(sum(1 for x in res.ranked if x.status != "OK")),
        # best strike, flat (legacy strike_select-compatible names)
        "strike": _s(best.strike if best else ""),
        "token": best.token if best else "",
        "tradingsymbol": best.tradingsymbol if best else "",
        "exchange": "NFO",
        "strike_score": _s(best.strike_score if best else ""),
        "confidence": _s(best.confidence if best else ""),
        "greeks_score": _s(best.greeks_score if best else ""),
        "execution_quality": _s(best.execution_quality if best else ""),
        "premium": _s(best.premium if best else ""),
        "delta": _s(best.delta if best else ""),
        "gamma": _s(best.gamma if best else ""),
        "theta_per_day": _s(best.theta_per_day if best else ""),
        "vega_per_point": _s(best.vega_per_point if best else ""),
        "iv": _s(best.iv if best else ""),
        "greeks_source": best.greeks_source if best else "",
        "theta_risk_pct": _s(best.theta_risk_pct if best else ""),
        "liquidity_score": _s(best.liquidity_score if best else ""),
        "liquidity_band": best.liquidity_band if best else "",
        "spread_pct": _s(best.spread_pct if best else ""),
        "lot_size": _s(best.lot_size if best else ""),
        # Adaptive Learning: the bucket this trade will be filed under when it closes.
        "regime": "",
        "bucket_key": best.bucket_key if best else "",
        "bucket_key_ext": best.bucket_key_ext if best else "",
        "hist_score": _s(best.hist_score if best else None),
        "learning_bucket": best.learning_bucket if best else "",
        "projected_premium": _s(proj.premium if proj else ""),
        "projected_premium_gain": _s(proj.premium_gain if proj else ""),
        "projected_premium_gain_iv_down": _s(proj.premium_gain_iv_down if proj else ""),
        "projected_delta": _s(proj.delta if proj else ""),
        "projected_premium_change_adverse": _s(proj.premium_change_adverse if proj else ""),
        "reasons": json.dumps(best.reasons if best else [], ensure_ascii=False),
        "oi_buildup": best.oi_buildup if best else "",
        "oi_trend_adj": _s(best.oi_trend_adj if best else ""),
        "gate_reasons": json.dumps(res.gate_reasons),
        "gate_shadow": json.dumps(res.gate_shadow),
        "min_top_score": _s(MIN_TOP_SCORE),
        "top": json.dumps([x.to_dict() for x in res.top], separators=(",", ":"), ensure_ascii=False),
        "ranked": json.dumps(
            [
                {"rank": x.rank, "tsym": x.tradingsymbol, "strike": x.strike, "status": x.status,
                 "score": x.strike_score, "reject": x.reject_reasons, "oi_adj": x.oi_trend_adj}
                for x in res.ranked
            ],
            separators=(",", ":"),
        ),
    }
    for k in ECHO_FIELDS:
        payload[f"entry_{k}"] = str(fields.get(k) or "")
    return payload


def main():
    symbols = set(load_symbols())
    r = redis.from_url(REDIS_URL, decode_responses=True)
    ensure_group(r, IN_STREAM, GROUP)

    log.info("loading ScripMaster ...")
    df = load_scripmaster()
    lot_sizes = build_lot_sizes(df)
    cfg = sie_config()
    log.info(
        "START reading %s, writing %s (around=%s hold_min=%s min_liq=%s max_spread=%s top_n=%s symbols=%d)",
        IN_STREAM, OUT_STREAM, STRIKES_AROUND, HOLD_MINUTES, MIN_LIQUIDITY, MAX_SPREAD_PCT, TOP_N, len(symbols),
    )

    last_emit_ms: dict[str, int] = {}
    learn_cache = {"ts": 0.0, "stats": None}

    while True:
        resp = r.xreadgroup(
            groupname=GROUP,
            consumername=CONSUMER,
            streams={IN_STREAM: ">"},
            count=2000,
            block=2000,
        )
        if not resp:
            continue

        now_ms = int(time.time() * 1000)
        ack_ids = []

        for _stream, msgs in resp:
            for msg_id, fields in msgs:
                ack_ids.append(msg_id)

                sym = str(fields.get("symbol") or "").strip().upper()
                log.debug("MSG_IN id=%s symbol=%s fields=%s", msg_id, sym, fields)
                if not sym or sym not in symbols:
                    log.debug("SKIP unknown_symbol id=%s symbol=%r", msg_id, sym)
                    continue

                signal = str(fields.get("signal") or "").strip().upper()
                side = normalize_side(signal)
                if not side:
                    log.debug("SKIP not_buy_signal symbol=%s signal=%s", sym, signal)
                    continue

                if trigger_is_stale(msg_id, fields, now_ms):
                    log.info("SKIP stale_signal symbol=%s id=%s bar_ts_ms=%s", sym, msg_id, fields.get("bar_ts_ms"))
                    continue

                prev = last_emit_ms.get(sym)
                if prev is not None and (now_ms - prev) < COOLDOWN_MS:
                    log.info("SKIP cooldown symbol=%s age_ms=%s", sym, now_ms - prev)
                    continue

                spot = safe_float(fields.get("price"))
                if spot is None or spot <= 0:
                    log.info("SKIP invalid_spot symbol=%s price=%r", sym, fields.get("price"))
                    continue

                contracts, expiry = build_atm_option_tokens(df, sym, spot, STRIKES_AROUND)
                if not contracts or not expiry:
                    log.info("SKIP no_option_chain symbol=%s", sym)
                    continue

                em = load_json_dict(r, f"{EXPECTED_MOVE_PREFIX}{sym}")
                regime = str((load_json_dict(r, REGIME_LATEST_KEY) or {}).get("regime") or "").upper()
                if SIE_USE_LEARNING and time.time() - learn_cache["ts"] > LEARN_CACHE_SEC:
                    learn_cache["stats"] = load_json_dict(r, LEARNING_STATS_KEY) or None
                    learn_cache["ts"] = time.time()
                em_pct = safe_float(em.get("expected_move_pct"))
                ctx = SIEContext(
                    symbol=sym,
                    side=side,
                    spot=spot,
                    expected_move=safe_float(em.get("final_expected_move")),
                    em_direction=str(em.get("direction") or ""),
                    em_pct=None if em_pct is None else abs(em_pct) * 100.0,
                    iv_trend=str(em.get("iv_trend") or ""),
                    trend_aligned=trend_aligned(fields, side),
                    time_to_expiry_years=time_to_expiry_years(expiry),
                    expiry_iso=str(expiry),
                    today_iso=dt.datetime.now(IST).date().isoformat(),
                    hold_minutes=HOLD_MINUTES,
                    risk_free_rate=RISK_FREE_RATE,
                    dividend_or_carry=GREEKS_DIVIDEND_YIELD,
                    regime=regime,
                    learning_stats=learn_cache["stats"] if SIE_USE_LEARNING else None,
                    learn_min_samples=LEARN_MIN_SAMPLES,
                    em_confidence=em_confidence(em),
                    em_move_signed=em_pct,
                )
                ctx = with_planned_hold(ctx, dt.datetime.now(IST))
                cands = [load_candidate(r, c, lot_sizes, now_ms) for c in contracts]
                window = select_window(cands, side, spot, STRIKES_AROUND)
                log.debug("LOGIC_IN symbol=%s ctx=%s candidates=%d", sym, ctx, len(window))

                res = rank_strikes(window, ctx, cfg)
                payload = build_payload(res, fields, str(expiry), now_ms, em)
                payload["regime"] = regime
                origin = trigger_origin_ms(msg_id, fields)
                payload["signal_ts_ms"] = "" if origin is None else str(origin)

                log.info(
                    "LOGIC symbol=%s status=%s side=%s phase=%s band=%s em=%s best=%s score=%s conf=%s "
                    "rejected=%s/%s reason=%s gate_shadow=%s",
                    sym, res.status, side, res.market_phase, payload["delta_band"], res.expected_move,
                    payload["tradingsymbol"], payload["strike_score"], payload["confidence"],
                    payload["rejected"], payload["candidates"], res.reason, res.gate_shadow,
                )

                r.xadd(OUT_STREAM, payload, maxlen=OUT_MAXLEN, approximate=True)
                r.set(f"{LATEST_KEY_PREFIX}{sym}", json.dumps(payload, separators=(",", ":")), ex=3600)

                if res.status == "OK":
                    last_emit_ms[sym] = now_ms
                    log.info("EMIT symbol=%s top=%s", sym, [x.tradingsymbol for x in res.top])
                else:
                    log.info("SKIP_RESULT symbol=%s reason=%s ranked=%s", sym, res.reason, payload["ranked"])

        if ack_ids:
            r.xack(IN_STREAM, GROUP, *ack_ids)


if __name__ == "__main__":
    main()
