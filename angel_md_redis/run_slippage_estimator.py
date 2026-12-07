"""
run_slippage_estimator.py
─────────────────────────
Module 19 — Slippage Estimator Redis wiring. This worker itself places / blocks nothing: it
publishes estimates and owns the fill join + recalibration (md:slippage:calib:{bucket}). The SAME
decision (evaluate_execution) is applied at execution by the Order Executor's slippage gate
(app/order_executor/slippage_gate.py, EXEC_SLIPPAGE_GATE_MODE off | shadow (default) | enforce),
which reads the calibration buckets written here.

Consumes md:icare (own consumer group). For every APPROVED sizing, reads the option's
latest quote (md:bidask:latest:{TSYM}: bid / ask / 5-level depth, from run_bidask_analyzer)
and estimates, BEFORE the order is placed, the entry VWAP fill walking the ask depth for
recommended_lots x lot_size, plus the exit side at the bid (round-trip cost vs mid).

Spec "Module 18: Slippage Estimator" (app/slippage_estimator.evaluate_execution):
  * a stale (> SLIPPAGE_MAX_QUOTE_AGE_SEC, default 3) / missing / crossed quote -> status
    STALE_QUOTE / NO_QUOTE / INVALID_BID_ASK, decision WAIT_FOR_FRESH_QUOTE (no estimate)
  * dynamic limit S_max = min(policy, trade economics, liquidity), recommended limit price,
    slice recommendation (slice_lots x slices), NetExpectedPnL, execution decision
  * the bucket's calibration bias (md:slippage:calib:{bucket}) is added to the estimate

Also consumes md:exec (own group) REPORT events: each fill is joined to its estimate
(md:slippage:by_source:{md:icare id}, else the contract's latest estimate made within
SLIPPAGE_JOIN_WINDOW_SEC before the command) -> estimation error, and the bucket is recalibrated.

  Stream : md:slippage:estimate
  Stream : md:slippage:fill_error             one record per joined fill (estimated vs actual)
  Key    : md:slippage:latest:{TRADINGSYMBOL}  (JSON, TTL)
  Key    : md:slippage:by_source:{icare id}    (JSON, TTL) estimate for the fill join
  Key    : md:slippage:calib:{bucket}          {bias_pct, status, flag, n, ...} current calibration
  Key    : md:slippage:calib:stats:{bucket}    {n, errors[]} model errors (% of reference)

EXIT side (app/slippage_exit.py): consumes md:exec:exit_request (own group) and, at the moment of
the request, estimates the SELL down the bid ladder for the requested units (reference = best bid;
stale / missing / crossed quote -> recorded with estimate_available=false, never joined). Executor
exit reports (md:exec EXIT_REPORT, and md:exec:exit_fill in paper / live; de-duplicated by the
executor's exit_id) are joined by position trade_id + request ts_ms (= the report's signal_ts_ms),
else the position's latest exit estimate within SLIPPAGE_EXIT_JOIN_WINDOW_SEC -> md:slippage:fill_error
(kind=EXIT, side=SELL) and the SELL bucket is recalibrated. Urgent exits (EMERGENCY policy, breaker /
data-stale / forced) use their own '|URGENT' bucket.

  Stream : md:slippage:estimate                 exit rows carry side=SELL, kind=EXIT, trade_id
  Key    : md:slippage:exit:{trade_id}:{request ts_ms}   (JSON, TTL) exit estimate for the join
  Key    : md:slippage:exit:latest:{trade_id}             (JSON, TTL) the position's latest exit estimate
  Key    : md:slippage:exit:joined:{exit_id}              (TTL) an exit report already joined
"""

from __future__ import annotations

import datetime as dt
import json
import os
import time
from typing import Dict, Optional

import redis

from app.logging_setup import setup_logger
from app.order_executor.market import quote_from_bidask
from app.market_vol import load_vol_regime
from app.option_pricing import IST
from app.slippage_calibration import (
    CalibrationConfig, base_bucket, bucket_key, join_fill, lookup_calibration, market_tag, recalibrate, update_stats,
)
from app.slippage_estimator import SlippagePolicy, estimate_slippage, evaluate_execution, round_trip_cost
from app.slippage_exit import ESTIMATED, ExitSlippageConfig, build_exit_estimate, join_exit_fill
from app.redis_store import ensure_group, load_json_dict
from app.utils import safe_float

from app.config import REDIS_URL  # loads .env (password) like every other worker
IN_STREAM = os.getenv("STREAM_ICARE", "md:icare")
EXEC_STREAM = os.getenv("STREAM_EXEC", "md:exec")
OUT_STREAM = os.getenv("STREAM_SLIPPAGE", "md:slippage:estimate")
ERROR_STREAM = os.getenv("STREAM_SLIPPAGE_FILL_ERROR", "md:slippage:fill_error")
EXIT_REQ_STREAM = os.getenv("STREAM_EXEC_EXIT_REQUEST", "md:exec:exit_request")
EXIT_FILL_STREAM = os.getenv("STREAM_EXEC_EXIT_FILL", "md:exec:exit_fill")
EXIT_PREFIX = os.getenv("SLIPPAGE_EXIT_PREFIX", "md:slippage:exit:")
EXIT_TTL_SEC = int(os.getenv("SLIPPAGE_EXIT_TTL_SEC", "86400"))
OUT_MAXLEN = int(os.getenv("STREAM_MAXLEN_SLIPPAGE", "100000"))
LATEST_PREFIX = os.getenv("SLIPPAGE_LATEST_PREFIX", "md:slippage:latest:")
BY_SOURCE_PREFIX = os.getenv("SLIPPAGE_BY_SOURCE_PREFIX", "md:slippage:by_source:")
CALIB_PREFIX = os.getenv("SLIPPAGE_CALIB_PREFIX", "md:slippage:calib:")
STATS_PREFIX = os.getenv("SLIPPAGE_CALIB_STATS_PREFIX", "md:slippage:calib:stats:")
# Only REAL broker fills train the applied calibration (md:slippage:calib:*, read by the executor's
# slippage gate, Trade Ranking and this worker). Shadow / paper fills come from the PaperBroker
# simulator: recorded (md:slippage:fill_error, calibrates=0) and kept in their own buckets under
# SIM_CALIB_PREFIX for comparison, never applied. SIM_CALIB_PREFIX must not start with CALIB_PREFIX.
CALIB_MODES = frozenset(m.strip().lower() for m in os.getenv("SLIPPAGE_CALIB_MODES", "live").split(",") if m.strip())
SIM_CALIB_PREFIX = os.getenv("SLIPPAGE_SIM_CALIB_PREFIX", "md:slippage:sim_calib:")
SIM_STATS_PREFIX = os.getenv("SLIPPAGE_SIM_CALIB_STATS_PREFIX", "md:slippage:sim_calib:stats:")
LATEST_TTL_SEC = int(os.getenv("SLIPPAGE_LATEST_TTL_SEC", "3600"))
BY_SOURCE_TTL_SEC = int(os.getenv("SLIPPAGE_BY_SOURCE_TTL_SEC", "86400"))
JOIN_WINDOW_MS = int(float(os.getenv("SLIPPAGE_JOIN_WINDOW_SEC", "120")) * 1000)
BIDASK_PREFIX = os.getenv("BIDASK_LATEST_PREFIX", "md:bidask:latest:")
MAX_SLIPPAGE_PCT = float(os.getenv("SLIPPAGE_MAX_PCT", os.getenv("EXEC_MAX_SLIPPAGE_PCT", "0.5")))
GROUP = os.getenv("SLIPPAGE_GROUP", "slippage")
CONSUMER = os.getenv("SLIPPAGE_CONSUMER", "slippage-1")

POLICY = SlippagePolicy.from_env()
CALIB = CalibrationConfig(
    min_samples=int(os.getenv("SLIPPAGE_CALIB_MIN_SAMPLES", "30")),
    holdout=float(os.getenv("SLIPPAGE_CALIB_HOLDOUT", "0.3")),
    max_bias_pct=float(os.getenv("SLIPPAGE_CALIB_MAX_BIAS_PCT", "2.0")),
)
EXIT_CFG = ExitSlippageConfig.from_env()

log = setup_logger("slippage_estimator")


def build_estimate(approval: dict, quote_doc: dict, now_ms: int, max_slippage_pct: float = MAX_SLIPPAGE_PCT,
                   calib: Optional[Dict[str, dict]] = None, policy: SlippagePolicy = POLICY,
                   market: str = "") -> dict:
    """
    Entry (BUY at the ask side) + exit (SELL at the bid side) estimate for one md:icare approval,
    plus the spec Module 18 execution decision. `calib` maps bucket -> calibration record.
    """
    q = quote_from_bidask(quote_doc)
    lots, lot_size = safe_float(approval.get("recommended_lots")), safe_float(approval.get("lot_size"))
    premium = safe_float(approval.get("premium"))
    entry = estimate_slippage(q, lots or 0, lot_size or 0, "BUY", reference=premium, max_slippage_pct=max_slippage_pct)
    exit_ = estimate_slippage(q, lots or 0, lot_size or 0, "SELL")
    depth_units = (safe_float(entry.get("filled_qty")) or 0.0) + (safe_float(entry.get("unfilled_qty")) or 0.0) \
        if entry.get("status") in ("OK", "PARTIAL") else None
    visible = sum(sz for _px, sz in q.ask_levels) if q and q.ask_levels else (q.ask_qty if q else None)
    bucket = bucket_key("BUY", entry.get("spread_pct"), entry.get("best_ask") or premium,
                        (lots or 0) * (lot_size or 0), visible, CALIB, market=market)
    cal = lookup_calibration(calib, bucket)           # tagged bucket, else its untagged base
    bias = float(cal.get("bias_pct") or 0.0) if cal else 0.0
    gross = safe_float(approval.get("gross_ev"))
    ex = evaluate_execution(q, lots or 0, lot_size or 0, now_ms, "BUY", policy, gross_ev_per_lot=gross,
                            charges_total=safe_float(approval.get("charges")), calibration_bias_pct=bias,
                            freeze_qty=safe_float(approval.get("freeze_qty")))
    ex.pop("estimate", None)       # same as `entry`
    status = entry.get("status")
    if ex["quote_check"] not in ("OK", "NO_QUOTE"):
        status = ex["quote_check"]     # STALE_QUOTE / INVALID_BID_ASK: never an estimate on it
    return {
        "ts_ms": now_ms,
        "symbol": str(approval.get("symbol") or ""),
        "tradingsymbol": str(approval.get("tradingsymbol") or ""),
        "side": str(approval.get("side") or ""),
        "trade_quality": approval.get("trade_quality"),
        "icare_ts_ms": approval.get("ts_ms"),
        "quote_ts_ms": q.ts_ms if q else None,
        "quote_age_ms": q.age_ms(now_ms) if q and (q.ts_ms or q.recv_ts_ms) else None,
        "entry": entry,
        "exit": exit_,
        "round_trip_cost": round_trip_cost(entry, exit_),
        "status": status,
        "flags": entry.get("flags", []),
        "bucket": bucket,
        "market_tag": market,
        "calibration_bucket": cal.get("used_bucket") if cal else None,
        "depth_units": depth_units,
        "calibration_bias_pct": bias,
        "execution": ex,
        "decision": ex.get("decision"),
        "s_max": (ex.get("limits") or {}).get("s_max"),
        "slice_lots": ex.get("slice_lots"),
        "slices": ex.get("slices"),
        "net_expected_pnl": ex.get("net_expected_pnl"),
    }


def load_calibration(r, bucket: str) -> Dict[str, dict]:
    """The bucket's record and its untagged base bucket's (the |EXP / |HV fallback)."""
    out: Dict[str, dict] = {}
    for b in dict.fromkeys((bucket, base_bucket(bucket))):
        doc = load_json_dict(r, f"{CALIB_PREFIX}{b}")
        if doc:
            out[b] = doc
    return out


def market_for(r, fields: dict, now_ms: int) -> str:
    """Bucket market tag: EXP on the contract's expiry day (IST), HV in a HIGH / EXTREME vol regime."""
    today = dt.datetime.fromtimestamp(now_ms / 1000, IST).date().isoformat()
    return market_tag(load_vol_regime(r, now_ms), str(fields.get("expiry") or "")[:10] == today)


def handle_message(r, fields: dict, now_ms: int, msg_id: Optional[str] = None) -> Optional[dict]:
    """Estimate one md:icare message; None when skipped (not APPROVED / no contract / no lots)."""
    if str(fields.get("status") or fields.get("execution_status") or "").upper() != "APPROVED":
        return None
    tsym = str(fields.get("tradingsymbol") or "").strip()
    if not tsym or not (safe_float(fields.get("recommended_lots")) or 0) > 0:
        return None
    quote_doc = load_json_dict(r, f"{BIDASK_PREFIX}{tsym}")
    market = market_for(r, fields, now_ms)
    est = build_estimate(fields, quote_doc, now_ms, market=market)
    cal = load_calibration(r, est["bucket"])
    if cal:   # re-run with the bucket's accepted bias
        est = build_estimate(fields, quote_doc, now_ms, calib=cal, market=market)
    est["source_id"] = msg_id or ""
    doc = json.dumps(est, separators=(",", ":"))
    r.xadd(OUT_STREAM, {"ts_ms": str(now_ms), "symbol": est["symbol"], "tradingsymbol": tsym,
                        "status": str(est["status"]), "decision": str(est["decision"] or ""),
                        "data": doc}, maxlen=OUT_MAXLEN, approximate=True)
    r.set(f"{LATEST_PREFIX}{tsym}", doc, ex=LATEST_TTL_SEC)
    if msg_id:
        r.set(f"{BY_SOURCE_PREFIX}{msg_id}", doc, ex=BY_SOURCE_TTL_SEC)
    log.info("LOGIC tsym=%s status=%s decision=%s slip_pct=%s fill_vwap=%s unfilled=%s s_max=%s slices=%sx%s "
             "net=%s bias=%s flags=%s", tsym, est["status"], est["decision"], est["entry"].get("slippage_pct"),
             est["entry"].get("vwap"), est["entry"].get("unfilled_qty"), est["s_max"], est["slices"],
             est["slice_lots"], est["net_expected_pnl"], est["calibration_bias_pct"], est["flags"])
    return est


def _report_from_fields(fields: dict) -> dict:
    rep = dict(fields)
    ch = fields.get("charges")
    if isinstance(ch, str) and ch.startswith("{"):
        try:
            rep["charges"] = json.loads(ch)
        except Exception:
            pass
    return rep


def find_estimate(r, report: dict) -> dict:
    """Estimate by md:icare source id, else the contract's latest one made within the join window."""
    sid = str(report.get("source_id") or "")
    if sid:
        est = load_json_dict(r, f"{BY_SOURCE_PREFIX}{sid}")
        if est:
            return est
    est = load_json_dict(r, f"{LATEST_PREFIX}{report.get('option_symbol') or ''}")
    recv = safe_float(report.get("received_ms"))
    ts = safe_float(est.get("ts_ms"))
    if est and recv and ts and recv - JOIN_WINDOW_MS <= ts <= recv + 5000:
        return est
    return {}


def handle_fill(r, fields: dict, now_ms: int) -> Optional[dict]:
    """md:exec REPORT with a fill -> estimation error + bucket recalibration; None when not joinable."""
    if str(fields.get("event") or "") != "REPORT" or not (safe_float(fields.get("filled_qty")) or 0) > 0:
        return None
    report = _report_from_fields(fields)
    est = find_estimate(r, report)
    if not est:
        log.info("JOIN_MISS trade=%s tsym=%s source=%s", report.get("trade_id"), report.get("option_symbol"),
                 report.get("source_id"))
        return None
    rec = join_fill(est, report, CALIB)
    if rec is None:
        return None
    return record_error(r, rec, now_ms, fill_mode(fields))


def fill_mode(fields: dict) -> str:
    """Execution mode of an executor report (`mode`, else `exec_mode`); '' when untagged."""
    return str(fields.get("mode") or fields.get("exec_mode") or "").strip().lower()


def record_error(r, rec: dict, now_ms: int, mode: str = "") -> dict:
    """Append a joined fill's model error to its bucket, recalibrate, publish md:slippage:fill_error.
    Only fills of a CALIB_MODES mode (default live) touch the applied calibration; others go to the
    simulated-fill buckets (SIM_*_PREFIX), which nothing reads for an estimate."""
    calibrates = mode in CALIB_MODES
    calib_prefix, stats_prefix = (CALIB_PREFIX, STATS_PREFIX) if calibrates else (SIM_CALIB_PREFIX, SIM_STATS_PREFIX)
    rec.update(exec_mode=mode, calibrates=int(calibrates))
    bucket = rec["bucket"]
    stats = update_stats(load_json_dict(r, f"{stats_prefix}{bucket}"), rec["model_error_pct"], CALIB)
    current = load_json_dict(r, f"{calib_prefix}{bucket}")
    cur_bias = float(current.get("bias_pct") or 0.0) if current.get("status") == "ACCEPTED" else 0.0
    cal = recalibrate(stats["errors"], CALIB, current_bias_pct=cur_bias)
    if cal["status"] != "ACCEPTED" and current.get("status") == "ACCEPTED":
        cal.update(status="ACCEPTED", bias_pct=cur_bias, last_attempt="REJECTED_OUT_OF_SAMPLE")   # keep the old one
    cal.update(bucket=bucket, ts_ms=now_ms)
    r.set(f"{stats_prefix}{bucket}", json.dumps(stats, separators=(",", ":")))
    r.set(f"{calib_prefix}{bucket}", json.dumps(cal, separators=(",", ":")))
    rec.update(ts_ms=now_ms, calibration_status=cal["status"], calibration_bias_pct=cal["bias_pct"],
               model_flag=cal.get("flag", ""))
    r.xadd(ERROR_STREAM, {k: "" if v is None else str(v) for k, v in rec.items()}, maxlen=OUT_MAXLEN,
           approximate=True)
    log.info("FILL_JOIN mode=%s calibrates=%s kind=%s trade=%s tsym=%s bucket=%s est=%s actual=%s err=%s n=%s calib=%s bias=%s flag=%s",
             mode or "?", int(calibrates), rec.get("kind", "ENTRY"), rec["trade_id"], rec["tradingsymbol"], bucket,
             rec["estimated_slippage_per_unit"], rec["actual_slippage_per_unit"], rec["error_per_unit"], stats["n"],
             cal["status"], cal["bias_pct"], cal.get("flag"))
    if cal.get("flag") and calibrates:
        log.warning("SLIPPAGE_MODEL_%s bucket=%s mean_error_pct=%s n=%s", cal["flag"], bucket,
                    cal["mean_error_pct"], cal["n"])
    return rec


# ── exit (SELL) side ──

def _msg_ms(msg_id: Optional[str]) -> int:
    try:
        return int(str(msg_id).split("-", 1)[0])
    except (TypeError, ValueError):
        return 0


def handle_exit_request(r, fields: dict, now_ms: int, msg_id: Optional[str] = None) -> Optional[dict]:
    """
    Estimate one md:exec:exit_request at request time (SELL down the bid ladder). None when it is
    not an exit of anything (no trade_id / contract / qty). A stale / missing quote is still
    published, with estimate_available=false, so the fill join can tell "no estimate" from "lost".
    """
    tid = str(fields.get("trade_id") or "").strip()
    tsym = str(fields.get("tradingsymbol") or "").strip().upper()
    if not tid or not tsym or not (safe_float(fields.get("qty")) or 0) > 0:
        return None
    req = dict(fields)
    if not safe_float(req.get("ts_ms")):
        req["ts_ms"] = str(_msg_ms(msg_id) or now_ms)
    q = quote_from_bidask(load_json_dict(r, f"{BIDASK_PREFIX}{tsym}"))
    market = market_for(r, req, now_ms)
    est = build_exit_estimate(req, q, now_ms, cfg=EXIT_CFG, calib_cfg=CALIB, market=market)
    if est["bucket"]:
        cal = load_calibration(r, est["bucket"])
        if cal:   # re-run with the bucket's accepted bias
            est = build_exit_estimate(req, q, now_ms, calib=cal, cfg=EXIT_CFG, calib_cfg=CALIB, market=market)
    est["source_id"] = msg_id or ""
    doc = json.dumps(est, separators=(",", ":"))
    r.xadd(OUT_STREAM, {"ts_ms": str(now_ms), "symbol": est["symbol"], "tradingsymbol": tsym, "side": "SELL",
                        "kind": "EXIT", "trade_id": tid, "status": str(est["status"]),
                        "decision": str(est["decision"] or ""), "data": doc}, maxlen=OUT_MAXLEN, approximate=True)
    r.set(f"{EXIT_PREFIX}{tid}:{est['request_ts_ms']}", doc, ex=EXIT_TTL_SEC)
    r.set(f"{EXIT_PREFIX}latest:{tid}", doc, ex=EXIT_TTL_SEC)
    log.info("EXIT_ESTIMATE trade=%s tsym=%s status=%s class=%s qty=%s bid=%s vwap=%s exp_slip=%s bucket=%s bias=%s",
             tid, tsym, est["status"], est["urgency_class"], est["qty"], est["reference_bid"],
             (est["exit"] or {}).get("vwap"), est["expected_slippage_per_unit"], est["bucket"],
             est["calibration_bias_pct"])
    return est


def find_exit_estimate(r, report: dict) -> dict:
    """Exit estimate by position trade_id + request time (the report's signal_ts_ms), else the latest in the window."""
    tid = str(report.get("trade_id") or "")
    if not tid:
        return {}
    sig = int(safe_float(report.get("signal_ts_ms")) or 0)
    if sig:
        est = load_json_dict(r, f"{EXIT_PREFIX}{tid}:{sig}")
        if est:
            return est
    est = load_json_dict(r, f"{EXIT_PREFIX}latest:{tid}")
    recv = safe_float(report.get("received_ms"))
    ts = safe_float(est.get("request_ts_ms")) or safe_float(est.get("ts_ms"))
    if est and recv and ts and recv - EXIT_CFG.join_window_ms <= ts <= recv + 5000:
        return est
    return {}


def handle_exit_fill(r, fields: dict, now_ms: int) -> Optional[dict]:
    """
    Executor exit report (md:exec EXIT_REPORT or md:exec:exit_fill) -> SELL fill error + bucket
    recalibration. None when unfilled, already joined, unmatched, or the estimate was unavailable.
    """
    if str(fields.get("event") or "EXIT_REPORT") != "EXIT_REPORT":
        return None
    if not (safe_float(fields.get("filled_qty")) or 0) > 0 or not safe_float(fields.get("avg_price")):
        return None
    xid = str(fields.get("exit_id") or "")
    done_key = f"{EXIT_PREFIX}joined:{xid}" if xid else ""
    if done_key and r.get(done_key):
        return None              # the same report arrives on md:exec and on md:exec:exit_fill
    est = find_exit_estimate(r, fields)
    if not est:
        log.info("EXIT_JOIN_MISS exit=%s trade=%s tsym=%s signal_ts=%s", xid, fields.get("trade_id"),
                 fields.get("tradingsymbol"), fields.get("signal_ts_ms"))
        return None
    if done_key:
        r.set(done_key, "1", ex=EXIT_TTL_SEC)
    if not est.get("estimate_available") or est.get("status") not in ESTIMATED:
        log.info("EXIT_NO_ESTIMATE exit=%s trade=%s status=%s (fill not joined)", xid, fields.get("trade_id"),
                 est.get("status"))
        return None
    rec = join_exit_fill(est, fields, CALIB)
    if rec is None:
        return None
    return record_error(r, rec, now_ms, fill_mode(fields))


def move_calibration_to_sim(r) -> int:
    """One-off: calibration written before 2026-12-07 was trained on simulated (shadow / paper) fills,
    because no live fill existed. Move every md:slippage:calib:{bucket} / stats:{bucket} to the
    SIM_* prefixes so nothing applies it. Returns the number of keys moved."""
    moved = 0
    for key in list(r.scan_iter(match=f"{CALIB_PREFIX}*", count=500)):
        if key.startswith(STATS_PREFIX):
            dest = f"{SIM_STATS_PREFIX}{key[len(STATS_PREFIX):]}"
        else:
            dest = f"{SIM_CALIB_PREFIX}{key[len(CALIB_PREFIX):]}"
        raw = r.get(key)
        if raw is None:
            continue
        r.set(dest, raw)
        r.delete(key)
        moved += 1
    return moved


def main():
    import sys
    r = redis.from_url(REDIS_URL, decode_responses=True)
    if "--move-calib-to-sim" in sys.argv[1:]:
        print(f"moved {move_calibration_to_sim(r)} calibration keys to {SIM_CALIB_PREFIX}*")
        return
    ensure_group(r, IN_STREAM, GROUP, start_id="$")
    ensure_group(r, EXEC_STREAM, GROUP, start_id="$")
    ensure_group(r, EXIT_REQ_STREAM, GROUP, start_id="$")
    ensure_group(r, EXIT_FILL_STREAM, GROUP, start_id="$")
    log.info("START calibration from modes=%s (others -> %s*)", sorted(CALIB_MODES), SIM_CALIB_PREFIX)
    log.info("START reading %s + %s + %s + %s, writing %s + %s + %s* + %s* (policy=%s calib=%s exit=%s)",
             IN_STREAM, EXEC_STREAM, EXIT_REQ_STREAM, EXIT_FILL_STREAM, OUT_STREAM, ERROR_STREAM, LATEST_PREFIX,
             EXIT_PREFIX, POLICY, CALIB, EXIT_CFG)
    streams = {IN_STREAM: ">", EXEC_STREAM: ">", EXIT_REQ_STREAM: ">", EXIT_FILL_STREAM: ">"}
    while True:
        resp = r.xreadgroup(groupname=GROUP, consumername=CONSUMER, streams=streams, count=200, block=2000)
        if not resp:
            continue
        for stream, msgs in resp:
            ids = []
            for msg_id, fields in msgs:
                ids.append(msg_id)
                try:
                    now = int(time.time() * 1000)
                    if stream == EXEC_STREAM:
                        if str(fields.get("event") or "") == "EXIT_REPORT":
                            handle_exit_fill(r, fields, now)
                        else:
                            handle_fill(r, fields, now)
                    elif stream == EXIT_REQ_STREAM:
                        handle_exit_request(r, fields, now, msg_id=msg_id)
                    elif stream == EXIT_FILL_STREAM:
                        handle_exit_fill(r, fields, now)
                    else:
                        handle_message(r, fields, now, msg_id=msg_id)
                except Exception as e:  # one bad message must not stop the worker
                    log.warning("ERROR id=%s %s", msg_id, e)
            if ids:
                r.xack(stream, GROUP, *ids)


if __name__ == "__main__":
    main()
