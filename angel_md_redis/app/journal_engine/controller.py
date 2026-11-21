"""
Journal controller (spec Module 20 §6, §8): lifecycle bookkeeping on top of JournalDB.

Fed with plain dicts by run_journal_engine.py (no Redis here), so it is unit-testable:

  on_signal()          md:icare APPROVED  -> remembered per contract, linked as SIGNAL
  on_entry_fill()      md:exec:fill        -> FILL event (broker / executor ids, dedup)
  on_position()        md:position:open:*  -> trade row + parameters at entry + ENTRY events
                                              + out-of-sample predictions (ai_predictions);
                                              merged partial fills update the row (FILL_MERGED)
  on_snapshot()        periodic snapshot   -> trade_market_snapshots (append-only)
  on_tsl()             md:tsl:state        -> TSL_ADJUST events: previous stop, new stop,
                                              reason (rule), % and trigger data
  on_exit_request()    md:exec:exit_request / on_exit_fill() md:exec:exit_fill -> events
  on_close()           md:journal record   -> CLOSE event; when no quantity is left the
                                              trade is CLOSED and its post-exit window starts
  finalize()           window over         -> excursions with timestamps, post-exit analysis,
                                              data-quality checks, counterfactual replay,
                                              labels, outcome, prediction scoring, report
  learn()              periodic            -> exit probabilities per policy, calibration,
                                              model version, recommendations (never applied)
  act()                operator            -> paper test / approve / reject a recommendation
"""

from __future__ import annotations

import datetime as dt
import json
from typing import Callable, Dict, List, Optional, Sequence, Tuple

from . import data_quality as DQ
from . import exit_probability as EP
from . import recommendation as RC
from .config import EngineConfig
from .database import JournalDB, decode
from .exit_replay import (CostFn, ExitPolicy, Leg, ReplayResult, TradePath, evaluate, parse_policies,
                          profit_lock_policy, replay)
from .path import IN_TRADE, POST_EXIT, excursions, merge_journal_marks, points_from_rows, post_exit_analysis
from .report import IST, build_report
from ..utils import safe_float

OPEN = "OPEN"
CLOSED = "CLOSED"          # exited, post-exit observation running
FINAL = "FINAL"            # analysed

SIGNAL_LINK_MS = 10 * 60_000
PREDICT_TARGETS = ("hit_fixed_stop", "exceptional")


def build_policies(cfg: EngineConfig) -> List[ExitPolicy]:
    pols = parse_policies(cfg.policies)
    if cfg.profit_lock_enabled:
        base = pols[0] if pols else ExitPolicy("BASE")
        pols.append(profit_lock_policy(
            f"PL_{cfg.pl_trigger_pct:g}_L{cfg.pl_lock_trail_pct:g}_R{cfg.pl_runner_trail_pct:g}",
            base.sl_pct, base.trail_pct, cfg.pl_trigger_pct, cfg.pl_lock_trail_pct, cfg.pl_runner_trail_pct,
            cfg.pl_lock_fraction))
    return pols


def eod_ts_ms(ts_ms: int, hhmm: str) -> int:
    d = dt.datetime.fromtimestamp(ts_ms / 1000.0, IST)
    hh, mm = (int(x) for x in hhmm.split(":"))
    return int(d.replace(hour=hh, minute=mm, second=0, microsecond=0).timestamp() * 1000)


def result_from_row(r: dict) -> ReplayResult:
    legs = r.get("legs_json")
    legs = json.loads(legs) if isinstance(legs, str) else (legs or [])
    return ReplayResult(
        trade_id=r["trade_id"], policy=r["policy"], entry_px=0.0, qty=0.0, exit_px=r["exit_px"],
        exit_ts_ms=r["exit_ts_ms"], exit_reason=r["exit_reason"], legs=tuple(Leg(**x) for x in legs),
        gross_pnl=r["gross_pnl"], costs=r["costs"], net_pnl=r["net_pnl"], gross_pct=r["gross_pct"],
        net_pct=r["net_pct"], mfe_held_pct=r["mfe_held_pct"], path_max_pct=r["path_max_pct"],
        capture_ratio=r["capture_ratio"], censored=bool(r["censored"]),
        flags=tuple(x for x in (r.get("flags") or "").split(",") if x), regime=r.get("regime") or "",
        entry_ts_ms=int(r.get("entry_ts_ms") or 0))


class JournalController:
    def __init__(self, db: JournalDB, cfg: EngineConfig, cost_fn: Optional[CostFn] = None,
                 journal_eod_hhmm: str = "15:20", params_fn: Optional[Callable[[], dict]] = None):
        self.db, self.cfg, self.cost_fn = db, cfg, cost_fn
        self.journal_eod = journal_eod_hhmm
        self.params_fn = params_fn or (lambda: {})
        self.policies = build_policies(cfg)
        self.baseline = next((p for p in self.policies if p.name == cfg.baseline_policy),
                             self.policies[0] if self.policies else None)
        self.model_version = EP.model_version_id(cfg.context_fields, cfg.milestones, cfg.min_samples, self.policies)
        self.pending_signals: Dict[str, Tuple[int, str, dict]] = {}
        self.pending_fills: Dict[str, List[Tuple[int, str, dict]]] = {}
        self.last_stop: Dict[str, Optional[float]] = {}
        self._labels: Optional[List[dict]] = None
        self._closed_ts: Dict[str, int] = {}
        for t in db.trades_by_status(OPEN):
            ev = db.events(t["trade_id"], "TSL_ADJUST")
            if ev:
                p = decode(ev[-1]).get("payload_json") or {}
                self.last_stop[t["trade_id"]] = safe_float(p.get("new_stop"))

    # ── lookup ──
    def open_trade_for(self, tsym: str) -> Optional[dict]:
        rows = self.db._rows("SELECT * FROM trades WHERE tradingsymbol = ? AND status = ? ORDER BY entry_ts_ms DESC",
                             [tsym, OPEN])
        return rows[0] if rows else None

    def dq(self, trade_id: Optional[str], check: str, detail: str, ts_ms: Optional[int], now_ms: int,
           severity: Optional[str] = None) -> None:
        i = DQ.issue(check, detail, ts_ms, severity)
        self.db.add_dq(trade_id, i["check"], i["severity"], i["detail"], i["ts_ms"], now_ms)

    # ── signals / fills ──
    def on_signal(self, fields: dict, msg_id: str, now_ms: int) -> None:
        if str(fields.get("status") or "").upper() != "APPROVED":
            return
        tsym = str(fields.get("tradingsymbol") or "")
        if tsym:
            ts = int(safe_float(fields.get("ts_ms")) or now_ms)
            self.pending_signals[tsym] = (ts, msg_id, dict(fields))

    def on_entry_fill(self, fields: dict, msg_id: str, now_ms: int) -> None:
        tsym = str(fields.get("tradingsymbol") or "")
        ref = str(fields.get("exec_trade_id") or msg_id)
        t = self.open_trade_for(tsym)
        ts = int(safe_float(fields.get("ts_ms")) or now_ms)
        if t is None:
            self.pending_fills.setdefault(tsym, []).append((ts, ref, dict(fields)))
            return
        if not self.db.add_event(t["trade_id"], ts, "FILL", "exec", dict(fields), ref, tsym, now_ms):
            self.dq(t["trade_id"], "DUPLICATE_FILL", f"fill {ref} delivered again", ts, now_ms)

    # ── trade registration ──
    def on_position(self, pos: dict, now_ms: int, regime: str = "") -> bool:
        """A md:position:open doc. True when the trade is new to the journal."""
        tid = str(pos.get("trade_id") or "")
        if not tid:
            return False
        tsym = str(pos.get("tradingsymbol") or "")
        existing = self.db.trade(tid)
        if existing:
            if existing["status"] == OPEN and (abs((safe_float(pos.get("qty")) or 0) - (existing["qty"] or 0)) > 1e-9 or
                                               abs((safe_float(pos.get("entry_premium")) or 0) - (existing["entry_premium"] or 0)) > 1e-9):
                self.db.update_trade(tid, {"qty": safe_float(pos.get("qty")), "lots": int(safe_float(pos.get("lots")) or 0),
                                           "entry_premium": safe_float(pos.get("entry_premium")), "updated_ms": now_ms})
                self.db.add_event(tid, now_ms, "FILL_MERGED", "journal",
                                  {"qty": pos.get("qty"), "avg_entry": pos.get("entry_premium")},
                                  f"{pos.get('qty')}@{pos.get('entry_premium')}", tsym, now_ms)
            return False
        self._register(pos, now_ms, regime, source="position")
        return True

    def _register(self, pos: dict, now_ms: int, regime: str, source: str) -> None:
        tid = str(pos["trade_id"])
        tsym = str(pos.get("tradingsymbol") or "")
        ctx = pos.get("context") if isinstance(pos.get("context"), dict) else \
            {k: pos.get(k) for k in ("market_phase", "probability", "trade_score", "grade", "risk_class",
                                     "chain_id", "parent_trade_id", "reentry_no", "exec_trade_id") if k in pos}
        entry_ts = int(safe_float(pos.get("entry_ts_ms")) or now_ms)
        sig = self.pending_signals.pop(tsym, None)
        sig = sig if sig and 0 <= entry_ts - sig[0] <= SIGNAL_LINK_MS else None
        params = dict(self.params_fn())
        self.db.insert_trade({
            "trade_id": tid, "symbol": pos.get("symbol"), "tradingsymbol": tsym, "side": pos.get("side"),
            "strike": safe_float(pos.get("strike")), "lot_size": safe_float(pos.get("lot_size")), "lots": int(safe_float(pos.get("lots")) or 0),
            "qty": safe_float(pos.get("qty")), "entry_ts_ms": entry_ts, "entry_premium": safe_float(pos.get("entry_premium")),
            "sl_premium": safe_float(pos.get("sl_premium")), "target_premium": safe_float(pos.get("target_premium")),
            "time_stop_ms": int(safe_float(pos.get("time_stop_ms")) or 0) or None,
            "exec_mode": pos.get("exec_mode") or pos.get("mode"), "status": OPEN,
            "signal_id": sig[1] if sig else None,
            "order_ids": [ctx.get("exec_trade_id")] if ctx.get("exec_trade_id") else [],
            "chain_id": ctx.get("chain_id") or None, "parent_trade_id": ctx.get("parent_trade_id") or None,
            "reentry_no": int(safe_float(ctx.get("reentry_no")) or 0),
            "strategy_version": self.cfg.strategy_version or params.get("strategy_version"),
            "model_version": self.model_version, "regime": regime or None, "context_json": ctx,
            "created_ms": now_ms, "updated_ms": now_ms,
        })
        self.db.set_parameters({
            "trade_id": tid, "captured_ms": now_ms, "sl_premium": safe_float(pos.get("sl_premium")),
            "target_premium": safe_float(pos.get("target_premium")), "time_stop_ms": int(safe_float(pos.get("time_stop_ms")) or 0),
            "tsl_mode": params.get("TSL_MODE"), "tsl_rule": params.get("tsl_rule"),
            "strategy_version": self.cfg.strategy_version or params.get("strategy_version"),
            "model_versions_json": {"exit_probability": self.model_version, "rank_mode": ctx.get("rank_mode"),
                                    "ev_source": ctx.get("ev_source")},
            "params_json": dict(params, risk={k: ctx.get(k) for k in (
                "max_risk_allowed", "risk_taken", "margin_used", "reward_risk", "recommended_lots",
                "icare_recommended_lots") if k in ctx}),
        })
        if sig:
            self.db.add_event(tid, sig[0], "SIGNAL", "icare", sig[2], sig[1], tsym, now_ms)
        self.db.add_event(tid, entry_ts, "ENTRY_DECISION", source, {
            "entry_premium": pos.get("entry_premium"), "sl_premium": pos.get("sl_premium"),
            "target_premium": pos.get("target_premium"), "lots": pos.get("lots"), "qty": pos.get("qty"),
            "est_slippage": ctx.get("exec_slippage"), "risk_taken": ctx.get("risk_taken"),
            "opened_forced": pos.get("opened_forced")}, "entry", tsym, now_ms)
        if str(pos.get("exec_mode") or "shadow") == "shadow":
            self.db.add_event(tid, entry_ts, "FILL", "paper_ask", {"fill_price": pos.get("entry_premium"),
                                                                   "qty": pos.get("qty")}, "paper", tsym, now_ms)
        for ts, ref, f in self.pending_fills.pop(tsym, []):
            if not self.db.add_event(tid, ts, "FILL", "exec", f, ref, tsym, now_ms):
                self.dq(tid, "DUPLICATE_FILL", f"fill {ref} delivered again", ts, now_ms)
        self._predict(tid, entry_ts, dict(ctx, regime=regime) if regime else ctx, now_ms)

    # ── predictions ──
    def _history(self) -> Tuple[List[dict], Dict[str, int]]:
        if self._labels is None:
            labels, closed = [], {}
            rows = self.db._rows(
                "SELECT o.labels_json, t.trade_id, t.exit_ts_ms FROM trade_outcomes o JOIN trades t "
                "ON t.trade_id = o.trade_id WHERE t.status = ? AND t.learning_ok = 1", [FINAL])
            for r in rows:
                closed[r["trade_id"]] = int(r["exit_ts_ms"] or 0)
                for lab in (json.loads(r["labels_json"] or "{}") or {}).values():
                    labels.append(lab)
            self._labels, self._closed_ts = labels, closed
        return self._labels, self._closed_ts

    def _predict(self, tid: str, entry_ts: int, ctx: dict, now_ms: int) -> None:
        labels, closed = self._history()
        for pol in self.policies:
            own = [x for x in labels if x["policy"] == pol.name]
            bucket, est = EP.predict_at_entry(own, entry_ts, ctx, self.cfg.context_fields, self.cfg.milestones,
                                              self.cfg.min_samples, closed)
            if not est.get("n"):
                continue
            targets = {f"before_stop_{k}": v for k, v in est["p_before_stop"].items()}
            targets.update({"hit_fixed_stop": est["p_hit_fixed_stop"], "exceptional": est["p_exceptional_capture"]})
            for name, pr in targets.items():
                self.db.add_prediction({
                    "trade_id": tid, "model_version": self.model_version, "ts_ms": now_ms, "policy": pol.name,
                    "bucket": bucket, "target": name, "predicted_p": pr["p"], "n": pr["n"], "ci_lo": pr["ci_lo"],
                    "ci_hi": pr["ci_hi"], "sufficient": int(est["sufficient"]),
                    "expected_net_pct": est.get("expected_net_pct")})

    # ── during the trade ──
    def on_snapshot(self, trade_id: str, tsym: str, row: dict, extra: Optional[str] = None) -> None:
        self.db.add_snapshot(trade_id, tsym, row, extra)

    def on_tsl(self, trade_id: str, tsl: dict, now_ms: int) -> bool:
        """md:tsl:state doc -> TSL_ADJUST event when the stop moved. True when recorded."""
        if not tsl or str(tsl.get("trade_id") or "") != trade_id:
            return False
        new = safe_float(tsl.get("stop"))
        prev = self.last_stop.get(trade_id)
        if new is None or (prev is not None and abs(new - prev) < 1e-9):
            return False
        t = self.db.trade(trade_id) or {}
        self.db.add_event(trade_id, now_ms, "TSL_ADJUST", "adaptive_tsl", {
            "prev_stop": prev if prev is not None else t.get("sl_premium"), "new_stop": new,
            "reason": tsl.get("tsl_rule") or ("INITIAL_SL" if not tsl.get("activated") else ""),
            "tsl_pct": tsl.get("tsl_pct"), "activated": tsl.get("activated"), "highest": tsl.get("highest"),
            "status": tsl.get("status")}, f"{new}", t.get("tradingsymbol"), now_ms)
        self.last_stop[trade_id] = new
        return True

    def on_exit_request(self, fields: dict, msg_id: str, now_ms: int) -> None:
        tid = str(fields.get("trade_id") or "")
        if tid and self.db.trade(tid):
            self.db.add_event(tid, int(safe_float(fields.get("ts_ms")) or now_ms), "EXIT_REQUEST", "journal", dict(fields),
                              msg_id, fields.get("tradingsymbol"), now_ms)

    def on_exit_fill(self, fields: dict, msg_id: str, now_ms: int) -> None:
        tid = str(fields.get("trade_id") or "")
        if tid and self.db.trade(tid):
            ref = str(fields.get("order_id") or fields.get("exec_trade_id") or msg_id)
            if not self.db.add_event(tid, int(safe_float(fields.get("ts_ms")) or now_ms), "EXIT_FILL", "exec", dict(fields),
                                     ref, fields.get("tradingsymbol"), now_ms):
                self.dq(tid, "DUPLICATE_FILL", f"exit fill {ref} delivered again", now_ms, now_ms)

    # ── close ──
    def on_close(self, rec: dict, msg_id: str, now_ms: int, still_open: bool, regime: str = "") -> Optional[str]:
        """A md:journal record. Returns the trade id when the trade is now fully CLOSED."""
        tid = str(rec.get("trade_id") or "")
        if not tid:
            return None
        if not self.db.trade(tid):
            self._register(dict(rec, context={k: rec.get(k) for k in ("market_phase", "probability", "chain_id",
                                                                     "parent_trade_id", "reentry_no")}),
                           now_ms, regime, source="journal_late")
            self.dq(tid, "LATE_REGISTRATION", "trade first seen at close: no in-trade snapshots", now_ms, now_ms)
        self.db.add_event(tid, int(safe_float(rec.get("exit_ts_ms")) or now_ms), "CLOSE", "journal", dict(rec), msg_id,
                          rec.get("tradingsymbol"), now_ms)
        if still_open:
            return None
        closes = [decode(e)["payload_json"] for e in self.db.events(tid, "CLOSE")]
        qty = sum(safe_float(c.get("qty")) or 0.0 for c in closes)
        exit_px = (sum((safe_float(c.get("exit_premium")) or 0.0) * (safe_float(c.get("qty")) or 0.0) for c in closes) / qty) if qty else None
        exit_ts = max(int(safe_float(c.get("exit_ts_ms")) or 0) for c in closes)
        t = self.db.trade(tid)
        until = min(exit_ts + int(self.cfg.post_exit_min * 60_000), eod_ts_ms(exit_ts, self.cfg.post_exit_eod_hhmm))
        self.db.update_trade(tid, {
            "status": CLOSED, "exit_ts_ms": exit_ts, "exit_premium": None if exit_px is None else round(exit_px, 4),
            "exit_qty": qty, "exit_reason": "+".join(dict.fromkeys(str(c.get("exit_reason") or "") for c in closes)),
            "holding_sec": round((exit_ts - int(t["entry_ts_ms"] or exit_ts)) / 1000.0, 3),
            "post_exit_until_ms": max(until, exit_ts), "updated_ms": now_ms,
            # the entered quantity is the sum of what was closed (merged fills included)
            "qty": max(safe_float(t.get("qty")) or 0.0, qty)})
        self.last_stop.pop(tid, None)
        return tid

    def due_for_finalize(self, now_ms: int) -> List[str]:
        return [t["trade_id"] for t in self.db.trades_by_status(CLOSED) if (t["post_exit_until_ms"] or 0) <= now_ms]

    # ── analysis ──
    def trade_path(self, t: dict, snaps: Sequence[dict]) -> TradePath:
        ctx = t.get("context_json")
        ctx = json.loads(ctx) if isinstance(ctx, str) and ctx else (ctx or {})
        ctx = {k: str(v) for k, v in ctx.items() if k in self.cfg.context_fields and v not in (None, "")}
        time_stop = eod_ts_ms(int(t["entry_ts_ms"]), self.journal_eod)
        if t.get("time_stop_ms"):
            time_stop = min(time_stop, int(t["time_stop_ms"]))
        return TradePath(trade_id=t["trade_id"], entry_px=float(t["entry_premium"]), entry_ts_ms=int(t["entry_ts_ms"]),
                         qty=float(t["qty"] or 0.0), lot_size=float(t["lot_size"] or 1.0),
                         points=tuple(points_from_rows(snaps)), time_stop_ms=time_stop,
                         regime=str(t.get("regime") or ""), context=ctx)

    def finalize(self, trade_id: str, now_ms: int) -> Optional[dict]:
        t = self.db.trade(trade_id)
        if not t or t["status"] == FINAL or not t.get("entry_premium"):
            return None
        snaps = self.db.snapshots(trade_id)
        events = [decode(e) for e in self.db.events(trade_id)]
        closes = [e["payload_json"] for e in events if e["event_type"] == "CLOSE"]
        entry, entry_ts = float(t["entry_premium"]), int(t["entry_ts_ms"])
        exit_ts = int(t["exit_ts_ms"] or now_ms)
        exit_px = safe_float(t["exit_premium"]) or entry
        points = points_from_rows(snaps)
        exc = excursions([p for p in points if p.phase != POST_EXIT], entry, entry_ts, exit_ts)
        for c in closes:
            exc = merge_journal_marks(exc, c, entry, entry_ts)
        post = post_exit_analysis([p for p in points if p.phase == POST_EXIT], exit_px, exit_ts, entry)
        issues = DQ.check_trade(t, snaps, [dict(e, tradingsymbol=e.get("tradingsymbol")) for e in events],
                                self.cfg.gap_sec)
        for i in issues:
            self.db.add_dq(trade_id, i["check"], i["severity"], i["detail"], i["ts_ms"], now_ms)
        ok = DQ.usable_for_learning(issues)
        tp = self.trade_path(t, snaps)
        labels = {}
        for pol in self.policies:
            res = replay(tp, pol, self.cfg.exit_slippage_pct, self.cost_fn)
            row = res.to_dict()
            row.update(policy_json=pol.to_dict(), computed_ms=now_ms, legs_json=row.pop("legs"),
                       flags=",".join(row["flags"]), hypothetical=1)
            self.db.add_counterfactual(row)
            labels[pol.name] = EP.label_trade(tp, pol, res, self.cfg.milestones)
        gross = sum(safe_float(c.get("gross_pnl", c.get("pnl"))) or 0.0 for c in closes)
        net = sum(safe_float(c.get("pnl")) or 0.0 for c in closes)
        chg = sum(safe_float(c.get("charges")) or 0.0 for c in closes)
        notional = entry * float(t["qty"] or 0.0)
        net_pct = round(net / notional * 100.0, 4) if notional else None
        gross_pct = round((exit_px / entry - 1.0) * 100.0, 4)
        mfe = exc["mfe_pct"] or 0.0
        top = max(self.cfg.milestones) if self.cfg.milestones else 100.0
        label = ("EXCEPTIONAL" if gross_pct >= top else "WIN" if net > 0 else
                 "STOPPED" if str(t.get("exit_reason") or "").startswith("SL") else "LOSS")
        self.db.set_outcome({
            "trade_id": trade_id, "computed_ms": now_ms, "exit_reason": t.get("exit_reason"),
            "gross_pnl": round(gross, 2), "charges": round(chg, 2), "net_pnl": round(net, 2),
            "gross_pct": gross_pct, "net_pct": net_pct, "win": int(net > 0),
            **{k: exc[k] for k in ("max_premium", "max_premium_ts_ms", "min_premium", "min_premium_ts_ms", "mfe_pct",
                                   "mae_pct", "time_to_mfe_sec", "time_to_mae_sec")},
            "mfe_capture": round(gross_pct / mfe, 4) if mfe > 1e-9 else None,
            "giveback_pct": round((exc["max_premium"] - exit_px) / entry * 100.0, 4),
            "post_exit_available": post.get("post_exit_available"), "post_exit_max": post.get("post_exit_max"),
            "post_exit_max_ts_ms": post.get("post_exit_max_ts_ms"), "post_exit_min": post.get("post_exit_min"),
            "missed_upside_pct": post.get("missed_upside_pct"), "outcome_label": label, "labels_json": labels,
            "post_exit_json": post, "dq_issues": len(issues)})
        for p in self.db.predictions(trade_id, scored=False):
            lab = labels.get(p["policy"])
            if not lab:
                continue
            tgt = p["target"]
            if tgt.startswith("before_stop_"):
                o = lab["before_stop"].get(tgt[len("before_stop_"):])
            else:
                o = lab.get(tgt)
            if o is not None:
                self.db.score_prediction(p["id"], int(o), now_ms)
        self.db.update_trade(trade_id, {"status": FINAL, "finalized_ms": now_ms, "learning_ok": int(ok),
                                        "updated_ms": now_ms})
        self._labels = None
        ctx = dict(tp.context, regime=tp.regime) if tp.regime else tp.context
        hist, closed = self._history()
        base = self.baseline.name if self.baseline else ""
        bucket, est = EP.predict_at_entry([x for x in hist if x["policy"] == base and x["trade_id"] != trade_id],
                                          entry_ts, ctx, self.cfg.context_fields, self.cfg.milestones,
                                          self.cfg.min_samples, closed)
        rep = build_report(self.db.trade(trade_id), self.db.outcome(trade_id), self.db.counterfactuals(trade_id),
                           snaps, events, est, bucket)
        rep["data_quality"] = [{"check": i["check"], "severity": i["severity"], "detail": i["detail"]} for i in issues]
        rep["learning_ok"] = ok
        return rep

    # ── learning ──
    def results_by_policy(self) -> Dict[str, List[ReplayResult]]:
        rows = self.db._rows(
            "SELECT c.* FROM counterfactual_exit_results c JOIN trades t ON t.trade_id = c.trade_id "
            "WHERE t.status = ? AND t.learning_ok = 1 ORDER BY c.entry_ts_ms", [FINAL])
        out: Dict[str, List[ReplayResult]] = {}
        for r in rows:
            out.setdefault(r["policy"], []).append(result_from_row(r))
        return out

    def learn(self, now_ms: int) -> dict:
        self._labels = None
        labels, _ = self._history()
        res = self.results_by_policy()
        top = max(self.cfg.milestones) if self.cfg.milestones else 100.0
        first = min(self.cfg.milestones) if self.cfg.milestones else 20.0
        probs = {p.name: EP.estimate([x for x in labels if x["policy"] == p.name], self.cfg.milestones,
                                     self.cfg.min_samples) for p in self.policies}
        metrics = {k: evaluate(v, top, first) for k, v in res.items()}
        scored = self.db.predictions(scored=True)
        calib = {}
        for tgt in sorted({p["target"] for p in scored}):
            calib[tgt] = EP.calibration((p["predicted_p"], p["outcome"]) for p in scored if p["target"] == tgt)
        n_trades = len({x["trade_id"] for x in labels})
        self.db.add_model_version({
            "version_id": self.model_version, "kind": EP.MODEL_KIND, "created_ms": now_ms,
            "features_json": list(self.cfg.context_fields),
            "config_json": {"milestones": list(self.cfg.milestones), "min_samples": self.cfg.min_samples,
                            "policies": [p.to_dict() for p in self.policies]},
            "dataset_json": {"trades": n_trades}})
        self.db.update_model_metrics(self.model_version, {"updated_ms": now_ms, "trades": n_trades,
                                                          "calibration": calib})
        recs = self._recommend(res, now_ms)
        return {"ts_ms": now_ms, "model_version": self.model_version, "trades": n_trades,
                "policy_metrics": metrics, "exit_probabilities": probs, "calibration": calib,
                "recommendations": [{k: r.get(k) for k in ("rec_id", "scope", "candidate", "baseline", "status",
                                                           "action", "evidence_strength", "text")} for r in recs]}

    def _scopes(self, res: Dict[str, List[ReplayResult]]) -> Dict[str, set]:
        """Trade-id sets per setup scope: ALL + each context bucket large enough for a holdout."""
        rows = self.db._rows("SELECT trade_id, regime, context_json FROM trades WHERE status = ? AND learning_ok = 1",
                             [FINAL])
        need = int(self.cfg.min_holdout / max(self.cfg.holdout_frac, 1e-9))
        scopes: Dict[str, set] = {}
        for r in rows:
            ctx = json.loads(r["context_json"] or "{}") or {}
            if r["regime"]:
                ctx["regime"] = r["regime"]
            for k in EP.bucket_keys(ctx, self.cfg.context_fields):
                scopes.setdefault(k, set()).add(r["trade_id"])
        return {k: v for k, v in scopes.items() if k == "ALL" or len(v) >= need}

    def _recommend(self, res: Dict[str, List[ReplayResult]], now_ms: int) -> List[dict]:
        if not self.baseline or self.baseline.name not in res:
            return []
        out = []
        existing = self.db.recommendations()
        for scope, ids in self._scopes(res).items():
            base = [x for x in res[self.baseline.name] if x.trade_id in ids]
            for pol in self.policies:
                if pol.name == self.baseline.name or pol.name not in res:
                    continue
                cand = [x for x in res[pol.name] if x.trade_id in ids]
                v = RC.validate_candidate(pol.name, self.baseline.name, cand, base, self.cfg.holdout_frac,
                                          self.cfg.min_holdout, self.cfg.min_benefit_pct, self.cfg.max_dd_worsen_pct,
                                          self.cfg.wf_folds, scope, max(self.cfg.milestones or (100.0,)))
                out.append(self._save_rec(scope, pol, v, now_ms, existing))
        return out

    def _save_rec(self, scope: str, pol: ExitPolicy, v: dict, now_ms: int, existing: List[dict]) -> dict:
        mine = [r for r in existing if r["scope"] == scope and r["candidate"] == pol.name
                and r["baseline"] == self.baseline.name]
        cur = mine[-1] if mine else None
        evidence = {k: v[k] for k in ("uncertainty", "walk_forward", "holdout_metrics", "train_metrics",
                                      "drawdown_ok")}
        fields = {"action": v["action"], "evidence_strength": v["evidence_strength"], "sample_size": v["sample_size"],
                  "holdout_n": v["holdout_n"], "expected_net_benefit_pct": v["expected_net_benefit_pct"],
                  "drawdown_impact_pct": v["drawdown_impact_pct"], "text": v["text"], "evidence_json": evidence,
                  "model_version": self.model_version, "updated_ms": now_ms}
        if cur and cur["status"] in (RC.PAPER_TESTING, RC.APPROVED):
            ev = dict(cur.get("evidence_json") or {})
            ev["latest_revalidation"] = dict(evidence, ts_ms=now_ms, status=v["status"], text=v["text"])
            row = dict(cur, evidence_json=ev, updated_ms=now_ms)
        elif cur and cur["status"] in (RC.PROPOSED, RC.INSUFFICIENT, RC.VALIDATED):
            hist = list(cur.get("history_json") or [])
            if v["status"] != cur["status"]:
                hist.append({"from": cur["status"], "to": v["status"], "by": "system", "ts_ms": now_ms,
                             "note": "revalidated"})
            row = dict(cur, status=v["status"], history_json=hist, **fields)
        elif cur and cur["status"] == v["status"]:
            return cur                                  # still rejected: no duplicate
        else:
            row = {"rec_id": f"REC-{now_ms}-{scope}-{pol.name}", "created_ms": now_ms, "scope": scope,
                   "candidate": pol.name, "baseline": self.baseline.name, "candidate_policy_json": pol.to_dict(),
                   "baseline_policy_json": self.baseline.to_dict(), "status": v["status"],
                   "history_json": [{"from": RC.PROPOSED, "to": v["status"], "by": "system", "ts_ms": now_ms,
                                     "note": "validated"}], **fields}
        self.db.save_recommendation(row)
        return row

    def act(self, rec_id: str, action: str, actor: str, now_ms: int, note: str = "", override: bool = False) -> dict:
        """Operator decision: action in paper / approve / reject. Recorded; never applied."""
        rec = self.db.recommendation(rec_id)
        if not rec:
            raise ValueError(f"unknown recommendation {rec_id}")
        target = {"paper": RC.PAPER_TESTING, "approve": RC.APPROVED, "reject": RC.REJECTED}.get(action)
        if not target:
            raise ValueError(f"unknown action {action}")
        paper = None
        if target == RC.APPROVED:
            res = self.results_by_policy()
            paper = RC.paper_evidence(res.get(rec["candidate"], []), res.get(rec["baseline"], []),
                                      int(rec.get("paper_started_ms") or now_ms), max(self.cfg.min_samples // 3, 1))
        state = dict(rec, history=rec.get("history_json") or [])
        new = RC.transition(state, target, actor, now_ms, note, paper, override)
        new["history_json"] = new.pop("history")
        self.db.save_recommendation(new)
        return new
