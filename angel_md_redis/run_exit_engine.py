"""
run_exit_engine.py
──────────────────
Exit Order Module (spec "16. Exit Order Module"), Redis wiring. Pure logic lives
in app/exit_decision.py. Decides WHEN to exit; never places an order — the
journal requests the SELL (md:exec:exit_request) and the Order Executor works it.

Every EXIT_LOOP_SEC, for each open position md:position:open:{TSYM} (written by
the journal):
  1. read the market snapshot (None when missing or older than its max age)
  2. evaluate the seven detectors + aggregator -> decision
  3. first exit decision of a position -> ONE EXIT_POSITION command on
     md:exit:command (SET NX md:exit:sent:{trade_id} also dedups across restarts)

Reads:
  md:bidask:latest:{TSYM|SYM}  md:optexit:latest:{TSYM}  md:tsl:state:{trade_id}
  md:liquidity:score:latest:{TSYM} (band RED -> severe, like optexit EXIT_NOW)
  md:imbalance:latest:{TSYM|SYM}  md:orderflow:latest:{TSYM|SYM}  md:volume:latest
  md:oi:latest:{TSYM} (strike OI)  md:oi:futures:latest:{SYM} (when published) else
  md:oi:underlying:latest:{SYM} (option-chain vote, labelled OPTION_CHAIN)
  md:expected_move:latest:{SYM}  md:supertrend:bias:latest:{SYM}  md:ema:cross:latest:{SYM}
  md:composite:latest:{SYM}  md:greeks:phase:latest:{TSYM}  md:candles:1m (swings)

Emits:
  Key    : md:exit:decision:{trade_id}   decision + market / Greeks snapshot (journal reads it)
  Key    : md:exit:state:{trade_id}      detector memory (high-water mark, persistence counters)
  Key    : md:exit:latest:{TSYM}
  Stream : md:exit:command               EXIT_POSITION (one per position)
  Stream : md:exit                       decision changes (warnings, exits, data alerts)

EXIT_ENGINE_MODE=shadow (default): decisions and commands are recorded, the journal
keeps its own exits and stores the engine's view on each closed trade.
EXIT_ENGINE_MODE=active: the journal closes on the engine's decision.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import time
from typing import Dict, List, Optional, Tuple

import redis

from app.candle_io import read_last_candles
from app.exit_decision import (
    ExitInputs,
    ExitPolicy,
    ExitState,
    build_command,
    decision_doc,
    evaluate,
    mark_emitted,
    should_emit,
)
from app.freshness import is_fresh_ts
from app.logging_setup import setup_logger
from app.market_structure import swing_points
from app.option_pricing import IST
from app.order_executor.market import quote_age_basis_ms
from app.trade_journal import PaperPosition
from app.redis_store import load_json_dict
from app.utils import safe_float

from app.config import REDIS_URL  # loads .env (password) like every other worker
POLICY = ExitPolicy.from_env()
ENABLED = os.getenv("EXIT_ENGINE_ENABLED", "1") == "1"
LOOP_SEC = float(os.getenv("EXIT_LOOP_SEC", "1"))
HEARTBEAT_SEC = float(os.getenv("EXIT_HEARTBEAT_SEC", "60"))
QUOTE_MAX_AGE_MS = int(float(os.getenv("EXIT_QUOTE_MAX_AGE_SEC", "30")) * 1000)
GREEKS_MAX_AGE_MS = int(float(os.getenv("EXIT_GREEKS_MAX_AGE_SEC", "120")) * 1000)
INPUT_MAX_AGE_MS = int(float(os.getenv("EXIT_INPUT_MAX_AGE_SEC", "180")) * 1000)
TSL_MAX_AGE_MS = int(float(os.getenv("JOURNAL_TSL_MAX_AGE_SEC", "60")) * 1000)
CANDLE_REFRESH_SEC = float(os.getenv("EXIT_CANDLE_REFRESH_SEC", "30"))
CANDLE_LIMIT = int(os.getenv("EXIT_CANDLE_LIMIT", "60"))
EOD_HHMM = os.getenv("JOURNAL_EOD_HHMM", "15:20")
STATE_TTL = int(os.getenv("EXIT_STATE_TTL_SEC", str(3 * 86400)))

OUT_STREAM = os.getenv("STREAM_EXIT", "md:exit")
COMMAND_STREAM = os.getenv("STREAM_EXIT_COMMAND", "md:exit:command")
OUT_MAXLEN = int(os.getenv("STREAM_MAXLEN_EXIT", "100000"))
DECISION_PREFIX = os.getenv("EXIT_DECISION_PREFIX", "md:exit:decision:")
STATE_PREFIX = os.getenv("EXIT_STATE_PREFIX", "md:exit:state:")
LATEST_PREFIX = os.getenv("EXIT_LATEST_PREFIX", "md:exit:latest:")
SENT_PREFIX = os.getenv("EXIT_SENT_PREFIX", "md:exit:sent:")

POSITION_OPEN_PREFIX = os.getenv("POSITION_OPEN_PREFIX", "md:position:open:")
BIDASK_PREFIX = os.getenv("BIDASK_LATEST_PREFIX", "md:bidask:latest:")
OPTEXIT_PREFIX = os.getenv("OPTEXIT_LATEST_PREFIX", "md:optexit:latest:")
LIQUIDITY_PREFIX = os.getenv("LIQUIDITY_SCORE_LATEST_PREFIX", "md:liquidity:score:latest:")
LIQUIDITY_MAX_AGE_MS = int(float(os.getenv("EXIT_LIQUIDITY_MAX_AGE_SEC", "60")) * 1000)
TSL_STATE_PREFIX = os.getenv("TSL_STATE_PREFIX", "md:tsl:state:")
IMBALANCE_PREFIX = os.getenv("IMBALANCE_LATEST_PREFIX", "md:imbalance:latest:")
ORDERFLOW_PREFIX = os.getenv("ORDERFLOW_LATEST_PREFIX", "md:orderflow:latest:")
VOLUME_KEY = os.getenv("VOLUME_LATEST_KEY", "md:volume:latest")
OI_PREFIX = os.getenv("OI_LATEST_PREFIX", "md:oi:latest:")
OI_FUT_PREFIX = os.getenv("OI_FUTURES_LATEST_PREFIX", "md:oi:futures:latest:")
OI_UND_PREFIX = os.getenv("OI_UNDERLYING_LATEST_PREFIX", "md:oi:underlying:latest:")
EM_PREFIX = os.getenv("EXPECTED_MOVE_LATEST_PREFIX", "md:expected_move:latest:")
ST_PREFIX = os.getenv("SUPERTREND_BIAS_LATEST_PREFIX", "md:supertrend:bias:latest:")
EMA_PREFIX = os.getenv("EMA_CROSS_LATEST_PREFIX", "md:ema:cross:latest:")
COMPOSITE_PREFIX = os.getenv("COMPOSITE_LATEST_PREFIX", "md:composite:latest:")
GREEKS_PREFIX = os.getenv("GREEKS_PHASE_LATEST_PREFIX", "md:greeks:phase:latest:")
VOL_WEAK_PREFIX = os.getenv("VOLUME_WEAKENING_LATEST_PREFIX", "md:exit:volume_weakening:latest:")
GREEKS_REGIME_PREFIX = os.getenv("GREEKS_REGIME_LATEST_PREFIX", "md:greeks:regime:latest:")
VOL_WEAK_MAX_AGE_MS = int(os.getenv("EXIT_VOL_WEAK_MAX_AGE_MS", "180000"))   # keyed by 1m bar time
CANDLES_1M = os.getenv("STREAM_CANDLES_1M", "md:candles:1m")

log = setup_logger("exit_engine")


# ── small helpers ──────────────────────────────────────────────────────

def _s(v) -> Optional[str]:
    s = str(v or "").strip()
    return s or None


def _flag(v) -> Optional[bool]:
    """"1" / "0" -> bool; "" or missing -> None (unknown)."""
    return None if v in (None, "") else str(v) == "1"


def futures_warmed(doc: dict) -> bool:
    """md:oi:futures doc whose build-up window covers at least half its target span (docs without the field pass)."""
    span, win = safe_float(doc.get("window_span_sec")), safe_float(doc.get("window_sec"))
    return span is None or not win or span >= 0.5 * win


def fresh(doc: dict, now_ms: int, max_age_ms: int = INPUT_MAX_AGE_MS, field: str = "ts_ms") -> dict:
    """The doc when its timestamp is recent, else {} (treated as missing)."""
    ts = safe_float((doc or {}).get(field))
    return doc if ts is not None and is_fresh_ts(int(ts), now_ms, max_age_ms) else {}


def flat(d: dict) -> Dict[str, str]:
    out = {}
    for k, v in d.items():
        if isinstance(v, (dict, list, tuple)):
            out[k] = json.dumps(v, separators=(",", ":"), default=str)
        elif isinstance(v, bool):
            out[k] = "1" if v else "0"
        else:
            out[k] = "" if v is None else str(v)
    return out


def minutes_left(pos: PaperPosition, now_ms: int, eod_hhmm: str = EOD_HHMM) -> float:
    """Expected remaining intraday hold: to the earlier of the time stop and the EOD cut-off."""
    now = dt.datetime.fromtimestamp(now_ms / 1000.0, IST)
    hh, mm = (int(x) for x in eod_hhmm.split(":"))
    eod = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
    left = max((eod - now).total_seconds() / 60.0, 0.0)
    if pos.time_stop_ms:
        left = min(left, max((pos.time_stop_ms - now_ms) / 60_000.0, 0.0))
    return round(left, 2)


_candle_cache: Dict[str, Tuple[float, list]] = {}


def swings_since(r: redis.Redis, sym: str, since_ms: int, now_ms: int) -> Tuple[Tuple[float, ...], Tuple[float, ...]]:
    """Confirmed underlying swing highs / lows since entry (oldest first), from live 1m candles."""
    ts, cs = _candle_cache.get(sym, (0.0, []))
    if time.time() - ts >= CANDLE_REFRESH_SEC:
        try:
            cs = read_last_candles(r, CANDLES_1M, sym, CANDLE_LIMIT)
        except Exception:
            cs = []
        _candle_cache[sym] = (time.time(), cs)
    if not cs or now_ms - cs[-1].ts_ms > INPUT_MAX_AGE_MS:
        return (), ()
    highs, lows = swing_points(cs)
    return (tuple(p for t, p in highs if t >= since_ms), tuple(p for t, p in lows if t >= since_ms))


# ── market snapshot ────────────────────────────────────────────────────

def build_inputs(r: redis.Redis, pos: PaperPosition, now_ms: int) -> ExitInputs:
    sym, tsym = pos.symbol.upper(), pos.tradingsymbol.upper()
    ba = load_json_dict(r, f"{BIDASK_PREFIX}{tsym}")
    q_ok = is_fresh_ts(quote_age_basis_ms(ba), now_ms, QUOTE_MAX_AGE_MS)
    bid, ask = (safe_float(ba.get("bid")), safe_float(ba.get("ask"))) if q_ok else (None, None)
    vanished = bool(q_ok and ask and ask > 0 and not (bid and bid > 0))
    if vanished:
        bid = None
    eq = fresh(load_json_dict(r, f"{BIDASK_PREFIX}{sym}"), now_ms, QUOTE_MAX_AGE_MS)
    opt = fresh(load_json_dict(r, f"{OPTEXIT_PREFIX}{tsym}"), now_ms, QUOTE_MAX_AGE_MS)
    vanished = vanished or str(opt.get("bids_vanished") or "") == "1"
    liq = fresh(load_json_dict(r, f"{LIQUIDITY_PREFIX}{tsym}"), now_ms, LIQUIDITY_MAX_AGE_MS)

    tsl = load_json_dict(r, f"{TSL_STATE_PREFIX}{pos.trade_id}")
    if str(tsl.get("trade_id") or "") != pos.trade_id or not fresh(tsl, now_ms, TSL_MAX_AGE_MS, "updated_ms"):
        tsl = {}

    imb_c = fresh(load_json_dict(r, f"{IMBALANCE_PREFIX}{tsym}"), now_ms)
    imb_u = fresh(load_json_dict(r, f"{IMBALANCE_PREFIX}{sym}"), now_ms)
    of_c = fresh(load_json_dict(r, f"{ORDERFLOW_PREFIX}{tsym}"), now_ms)
    of_u = fresh(load_json_dict(r, f"{ORDERFLOW_PREFIX}{sym}"), now_ms)
    vol_all = load_json_dict(r, VOLUME_KEY)
    vol = vol_all.get(sym) if isinstance(vol_all.get(sym), dict) else {}
    vol = fresh(vol, now_ms)
    oi_c = fresh(load_json_dict(r, f"{OI_PREFIX}{tsym}"), now_ms)
    fut = fresh(load_json_dict(r, f"{OI_FUT_PREFIX}{sym}"), now_ms)
    if fut and not futures_warmed(fut):
        fut = {}                      # derivs poller still filling its window: use the option-chain vote
    if fut:
        und_b, und_src = _s(fut.get("buildup_type") or fut.get("dominant_buildup")), "FUTURES"
    else:
        oi_u = fresh(load_json_dict(r, f"{OI_UND_PREFIX}{sym}"), now_ms)
        und_b, und_src = _s(oi_u.get("dominant_buildup")), ("OPTION_CHAIN" if oi_u else "")
    em = fresh(load_json_dict(r, f"{EM_PREFIX}{sym}"), now_ms)
    st = fresh(load_json_dict(r, f"{ST_PREFIX}{sym}"), now_ms)
    ema = fresh(load_json_dict(r, f"{EMA_PREFIX}{sym}"), now_ms)
    comp = fresh(load_json_dict(r, f"{COMPOSITE_PREFIX}{sym}"), now_ms)
    gk = fresh(load_json_dict(r, f"{GREEKS_PREFIX}{tsym}"), now_ms, GREEKS_MAX_AGE_MS)
    vw = fresh(load_json_dict(r, f"{VOL_WEAK_PREFIX}{sym}"), now_ms, VOL_WEAK_MAX_AGE_MS)
    gr = fresh(load_json_dict(r, f"{GREEKS_REGIME_PREFIX}{sym}"), now_ms)
    highs, lows = swings_since(r, sym, pos.entry_ts_ms, now_ms)
    em_pct = safe_float(em.get("expected_move_pct"))
    vsig = _s(vol.get("signal"))
    return ExitInputs(
        now_ms=now_ms,
        bid=bid, ask=ask,
        ltp=safe_float(ba.get("ltp")) if q_ok else None,
        bid_qty=safe_float(ba.get("bid_qty")) if q_ok else None,
        bids_vanished=vanished,
        optexit_status=_s(opt.get("exit_status")),
        liquidity_band=_s(liq.get("liquidity_band")),
        liquidity_red_streak=(int(safe_float(liq.get("red_streak")))
                              if safe_float(liq.get("red_streak")) is not None else None),
        spot=safe_float(eq.get("mid")) or safe_float(eq.get("ltp")),
        tsl_stop=safe_float(tsl.get("stop")),
        tsl_activated=bool(tsl.get("activated")) if tsl else None,
        tsl_status=_s(tsl.get("status")),
        tsl_highest=safe_float(tsl.get("highest")),
        tsl_pct=safe_float(tsl.get("tsl_pct")),
        contract_imbalance=_s(imb_c.get("signal")),
        contract_flow_bias=_s(of_c.get("bias")),
        und_flow_bias=_s(of_u.get("bias")),
        und_imbalance=_s(imb_u.get("signal")),
        volume_signal=vsig,
        volume_surge=bool(vsig and vsig.lower().startswith("strong")),
        strike_oi_buildup=_s(oi_c.get("buildup_type")),
        und_buildup=und_b,
        und_buildup_source=und_src,
        em_pct=None if em_pct is None else em_pct * 100.0,
        em_confidence=safe_float(em.get("confidence")),
        direction_score=safe_float(em.get("direction_score")),
        st_bias=_s(st.get("bias")),
        ema9=safe_float(ema.get("ema9")),
        ema26=safe_float(ema.get("ema26")),
        ema_bar_ts_ms=int(safe_float(ema.get("bar_ts_ms")) or 0) or None,
        composite_score=safe_float(comp.get("score")),
        volume_weak_ce=_flag(vw.get("exit_ce")),
        volume_weak_pe=_flag(vw.get("exit_pe")),
        greeks_regime=_s(gr.get("regime")),
        greeks_exit_readiness=safe_float(gr.get("exit_readiness")),
        und_swing_highs=highs,
        und_swing_lows=lows,
        greeks_fresh=bool(gk),
        delta=safe_float(gk.get("delta")),
        gamma=safe_float(gk.get("gamma")),
        theta=safe_float(gk.get("theta")),
        vega=safe_float(gk.get("vega")),
        iv=safe_float(gk.get("iv")),
        hold_minutes_left=minutes_left(pos, now_ms),
    )


# ── one position ───────────────────────────────────────────────────────

_last_sig: Dict[str, tuple] = {}
_last_beat: Dict[str, float] = {}


def _event_due(trade_id: str, sig: tuple) -> str:
    if _last_sig.get(trade_id) != sig:
        _last_sig[trade_id] = sig
        _last_beat[trade_id] = time.time()
        return "CHANGE"
    if time.time() - _last_beat.get(trade_id, 0.0) >= HEARTBEAT_SEC:
        _last_beat[trade_id] = time.time()
        return "HEARTBEAT"
    return ""


def process_position(r: redis.Redis, pos: PaperPosition, now_ms: int, policy: ExitPolicy = POLICY,
                     inp: Optional[ExitInputs] = None) -> Tuple[dict, Optional[dict]]:
    """Evaluate one position; returns (decision doc, EXIT_POSITION command or None)."""
    sd = load_json_dict(r, f"{STATE_PREFIX}{pos.trade_id}")
    st = ExitState.from_dict(sd) if sd.get("trade_id") == pos.trade_id else None
    inp = inp or build_inputs(r, pos, now_ms)
    st, dec = evaluate(pos, st, inp, policy)
    cmd = None
    if should_emit(st, dec):
        st = mark_emitted(st, now_ms)
        cmd = build_command(pos, st, dec, now_ms)
        if r.set(f"{SENT_PREFIX}{pos.trade_id}", st.exit_id, nx=True, ex=STATE_TTL):
            r.xadd(COMMAND_STREAM, flat(dict(cmd, mode=policy.mode)), maxlen=OUT_MAXLEN, approximate=True)
            log.info("EXIT_POSITION %s trade=%s primary=%s triggered=%s urgency=%s px=%s tsl=%s fib=%s mode=%s",
                     pos.tradingsymbol, pos.trade_id, dec.primary_reason, list(dec.triggered_reasons),
                     dec.urgency, dec.current_price, dec.trailing_stop, dec.fib_price, policy.mode)
        else:
            cmd = None                      # already sent before a restart: never twice
    r.set(f"{STATE_PREFIX}{pos.trade_id}", json.dumps(st.to_dict(), separators=(",", ":")), ex=STATE_TTL)
    doc = decision_doc(pos, st, dec, inp, policy, now_ms)
    r.set(f"{DECISION_PREFIX}{pos.trade_id}", json.dumps(doc, separators=(",", ":"), default=str), ex=STATE_TTL)
    r.set(f"{LATEST_PREFIX}{pos.tradingsymbol}", json.dumps(doc, separators=(",", ":"), default=str), ex=STATE_TTL)
    ev = _event_due(pos.trade_id, (dec.should_exit, dec.primary_reason, dec.warnings, dec.alerts))
    if ev:
        r.xadd(OUT_STREAM, flat({
            "event": ev, "ts_ms": now_ms, "trade_id": pos.trade_id, "tradingsymbol": pos.tradingsymbol,
            "symbol": pos.symbol, "mode": policy.mode, "should_exit": dec.should_exit,
            "primary_reason": dec.primary_reason, "triggered_reasons": list(dec.triggered_reasons),
            "warnings": list(dec.warnings), "alerts": list(dec.alerts), "urgency": dec.urgency,
            "current_price": dec.current_price, "high": dec.high, "trailing_stop": dec.trailing_stop,
            "fib_price": dec.fib_price, "effective_stop": dec.effective_stop,
        }), maxlen=OUT_MAXLEN, approximate=True)
        if ev == "CHANGE" and ("MARKET_DATA_STALE" in dec.alerts):
            log.warning("DATA_STALE %s trade=%s — price-based exits paused, journal TIME/EOD still apply",
                        pos.tradingsymbol, pos.trade_id)
        elif ev == "CHANGE" and dec.warnings:
            log.info("EXIT_WARNING %s trade=%s warnings=%s", pos.tradingsymbol, pos.trade_id, list(dec.warnings))
    return doc, cmd


def run_once(r: redis.Redis, now_ms: int, policy: ExitPolicy = POLICY) -> List[dict]:
    docs = []
    for key in list(r.scan_iter(match=f"{POSITION_OPEN_PREFIX}*", count=500)):
        d = load_json_dict(r, key)
        if not d or "trade_id" not in d:
            continue                        # not a journal position
        try:
            pos = PaperPosition.from_dict(d)
            docs.append(process_position(r, pos, now_ms, policy)[0])
        except Exception:
            log.exception("EVAL_FAILED key=%s", key)
    return docs


def main():
    r = redis.from_url(REDIS_URL, decode_responses=True)
    log.info("START exit engine mode=%s loop=%ss policy=%s enabled=%s", POLICY.mode, LOOP_SEC, POLICY.to_dict(), ENABLED)
    while True:
        t0 = time.time()
        if ENABLED:
            run_once(r, int(t0 * 1000))
        time.sleep(max(LOOP_SEC - (time.time() - t0), 0.05))


if __name__ == "__main__":
    main()
