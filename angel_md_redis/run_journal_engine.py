"""
run_journal_engine.py
─────────────────────
Module 20 (spec) — AI-Driven Trade Journal Engine. Observes only: places no orders and
changes no live parameter. Builds the historical trade database on top of the paper /
live journal (run_trade_journal.py) and learns from the recorded premium paths.

Reads (consumer group JE_GROUP, created at "$" — the SQLite file is the history):
  md:icare                 APPROVED signals (linked to the trade as SIGNAL)
  md:exec:fill             entry fills (FILL, deduplicated by exec_trade_id)
  md:exec:exit_request     exit triggers (EXIT_REQUEST: reason + bid at the trigger)
  md:exec:exit_fill        broker-confirmed exits (EXIT_FILL)
  md:journal               closed (or partially closed) trades (CLOSE)
Polls every JE_SNAPSHOT_SEC:
  md:position:open:*       new trades / merged fills; a snapshot per open trade from
  md:bidask:latest:{TSYM|SYM}, md:greeks:phase:latest:{TSYM}, md:oi:latest:{TSYM},
  md:oi:underlying:latest:{SYM}, md:expected_move:latest:{SYM}, md:supertrend:bias:latest:{SYM},
  md:ema:cross:latest:{SYM}, md:liquidity:score:latest:{TSYM}, md:imbalance:latest:{TSYM},
  md:regime:latest, md:tsl:latest:{TSYM}; md:tsl:state:{trade_id} -> TSL_ADJUST events
  closed trades keep being snapshotted (phase POST_EXIT) for JE_POST_EXIT_MIN

Writes:
  SQLite JE_DB_PATH (see app/journal_engine/database.py for the tables)
  md:journal:learning              stream, one row per analysed trade
  md:journal:report:{trade_id}     per-trade learning report (JSON, 7 days)
  md:journal:exit_prob:latest      exit probabilities / policy comparison / calibration
  md:journal:recommendations:latest recommendations with evidence + status
  md:journal:recommendation        stream: operator decisions (paper / approve / reject)
  md:journal:engine:latest         heartbeat (open trades, watch list, db errors)

Operator CLI (recommendations are NEVER applied automatically):
  python run_journal_engine.py --list
  python run_journal_engine.py --paper   REC_ID --by NAME [--note TEXT]
  python run_journal_engine.py --approve REC_ID --by NAME [--note TEXT] [--override]
  python run_journal_engine.py --reject  REC_ID --by NAME [--note TEXT]
  python run_journal_engine.py --report TRADE_ID
  python run_journal_engine.py --learn
  python run_journal_engine.py --export DIR          (every table as CSV)
  python run_journal_engine.py --backtest [--all]    Fyers backtest evidence (separate read-only file
                                                     JE_BACKTEST_EVIDENCE; VALIDATED only unless --all)
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import time
from typing import Dict, Optional

import redis

from app.journal_engine import config as JC
from app.journal_engine.controller import CLOSED, OPEN, JournalController
from app.journal_engine.database import JournalDB, decode
from app.journal_engine.path import IN_TRADE, POST_EXIT, build_snapshot, snapshot_extra
from app.journal_engine.report import render_text
from app.logging_setup import setup_logger
from app.order_executor.charges import charges, load_rates
from app.redis_store import load_json_dict

from app.config import REDIS_URL  # loads .env (password) like every other worker
GROUP = os.getenv("JE_GROUP", "journal_engine")
CONSUMER = os.getenv("JE_CONSUMER", "journal-engine-1")
LEARN_SEC = float(os.getenv("JE_LEARN_SEC", "900"))
VANISH_SEC = float(os.getenv("JE_VANISH_SEC", "180"))

S_ICARE = os.getenv("STREAM_ICARE", "md:icare")
S_FILL = os.getenv("STREAM_EXEC_FILL", "md:exec:fill")
S_EXIT_REQ = os.getenv("STREAM_EXEC_EXIT_REQUEST", "md:exec:exit_request")
S_EXIT_FILL = os.getenv("STREAM_EXEC_EXIT_FILL", "md:exec:exit_fill")
S_JOURNAL = os.getenv("STREAM_JOURNAL", "md:journal")
S_LEARNING = os.getenv("STREAM_JOURNAL_LEARNING", "md:journal:learning")
S_RECS = os.getenv("STREAM_JOURNAL_RECOMMENDATION", "md:journal:recommendation")
OUT_MAXLEN = int(os.getenv("STREAM_MAXLEN_JOURNAL_LEARNING", "50000"))

POSITION_OPEN_PREFIX = os.getenv("POSITION_OPEN_PREFIX", "md:position:open:")
BIDASK_PREFIX = os.getenv("BIDASK_LATEST_PREFIX", "md:bidask:latest:")
GREEKS_PREFIX = os.getenv("GREEKS_PHASE_LATEST_PREFIX", "md:greeks:phase:latest:")
OI_PREFIX = os.getenv("OI_LATEST_PREFIX", "md:oi:latest:")
OI_UND_PREFIX = os.getenv("OI_UNDERLYING_LATEST_PREFIX", "md:oi:underlying:latest:")
EM_PREFIX = os.getenv("EXPECTED_MOVE_LATEST_PREFIX", "md:expected_move:latest:")
ST_PREFIX = os.getenv("SUPERTREND_BIAS_LATEST_PREFIX", "md:supertrend:bias:latest:")
EMA_PREFIX = os.getenv("EMA_CROSS_LATEST_PREFIX", "md:ema:cross:latest:")
LIQUIDITY_PREFIX = os.getenv("LIQUIDITY_SCORE_LATEST_PREFIX", "md:liquidity:score:latest:")
IMBALANCE_PREFIX = os.getenv("IMBALANCE_LATEST_PREFIX", "md:imbalance:latest:")
REGIME_KEY = os.getenv("REGIME_LATEST_KEY", "md:regime:latest")
TSL_LATEST_PREFIX = os.getenv("TSL_LATEST_PREFIX", "md:tsl:latest:")
TSL_STATE_PREFIX = os.getenv("TSL_STATE_PREFIX", "md:tsl:state:")

REPORT_PREFIX = "md:journal:report:"
EXIT_PROB_KEY = "md:journal:exit_prob:latest"
RECS_KEY = "md:journal:recommendations:latest"
HEARTBEAT_KEY = "md:journal:engine:latest"
DB_ERRORS_KEY = "md:journal:engine:db_errors"

PARAM_ENV_PREFIXES = ("TSL_", "JOURNAL_", "ICARE_", "PROB_", "RANK_", "EXEC_MODE", "PAPER_", "SIE_")
TSL_RULE_DESC = ("Module 18 adaptive TSL: ICARE fixed SL until the trail reaches breakeven, then "
                 "stop = highest bid x (1 - tsl%), tsl% from the volatility / trend table with profit tiers, "
                 "ratchet only (exact per-tick rule in TSL_ADJUST events)")

RATES = load_rates()
log = setup_logger("journal_engine")


def cost_fn(side: str, turnover: float, orders: int) -> float:
    return charges(side, turnover, orders, RATES)["total"]


_GIT: Optional[str] = None


def strategy_version() -> str:
    global _GIT
    if _GIT is None:
        try:
            _GIT = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True,
                                  timeout=5, cwd=os.path.dirname(os.path.abspath(__file__))).stdout.strip() or "unknown"
        except Exception:
            _GIT = "unknown"
    return _GIT


def params_snapshot() -> dict:
    """Strategy / risk / TSL settings as they are at entry (env), stored with the trade."""
    env = {k: v for k, v in os.environ.items() if k.startswith(PARAM_ENV_PREFIXES)}
    env.setdefault("TSL_MODE", "shadow")
    return dict(env, tsl_rule=TSL_RULE_DESC, strategy_version=strategy_version())


def ensure_group(r, stream: str) -> None:
    try:
        r.xgroup_create(stream, GROUP, id="$", mkstream=True)
    except redis.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


def market_docs(r, sym: str, tsym: str) -> Dict[str, dict]:
    return {
        "bidask": load_json_dict(r, f"{BIDASK_PREFIX}{tsym}"), "eq": load_json_dict(r, f"{BIDASK_PREFIX}{sym}"),
        "greeks": load_json_dict(r, f"{GREEKS_PREFIX}{tsym}"), "oi": load_json_dict(r, f"{OI_PREFIX}{tsym}"),
        "oi_und": load_json_dict(r, f"{OI_UND_PREFIX}{sym}"), "em": load_json_dict(r, f"{EM_PREFIX}{sym}"),
        "st": load_json_dict(r, f"{ST_PREFIX}{sym}"), "ema": load_json_dict(r, f"{EMA_PREFIX}{sym}"),
        "liq": load_json_dict(r, f"{LIQUIDITY_PREFIX}{tsym}"), "imb": load_json_dict(r, f"{IMBALANCE_PREFIX}{tsym}"),
        "regime": load_json_dict(r, REGIME_KEY), "tsl": load_json_dict(r, f"{TSL_LATEST_PREFIX}{tsym}"),
    }


class Engine:
    def __init__(self, r, ctrl: JournalController, cfg: JC.EngineConfig):
        self.r, self.ctrl, self.cfg = r, ctrl, cfg
        self.max_age_ms = int(cfg.max_quote_age_sec * 1000)
        self.missing_since: Dict[str, int] = {}
        self.vanished_logged: set = set()
        self.db_errors = 0

    def safe(self, what: str, fn, *a, **kw):
        """DB failures are detected and logged (spec §11), never silently ignored or fatal."""
        try:
            return fn(*a, **kw)
        except sqlite3.Error as e:
            self.db_errors += 1
            log.error("DB_ERROR %s: %s", what, e)
            try:
                self.r.incr(DB_ERRORS_KEY)
            except Exception:
                pass
            return None

    def regime(self) -> str:
        return str(load_json_dict(self.r, REGIME_KEY).get("regime") or "")

    # streams
    def handle(self, stream: str, msg_id: str, fields: dict, now_ms: int) -> None:
        c = self.ctrl
        if stream == S_ICARE:
            c.on_signal(fields, msg_id, now_ms)
        elif stream == S_FILL:
            self.safe("fill", c.on_entry_fill, fields, msg_id, now_ms)
        elif stream == S_EXIT_REQ:
            self.safe("exit_request", c.on_exit_request, fields, msg_id, now_ms)
        elif stream == S_EXIT_FILL:
            self.safe("exit_fill", c.on_exit_fill, fields, msg_id, now_ms)
        elif stream == S_JOURNAL:
            tsym = str(fields.get("tradingsymbol") or "")
            doc = load_json_dict(self.r, f"{POSITION_OPEN_PREFIX}{tsym}")
            still_open = str(doc.get("trade_id") or "") == str(fields.get("trade_id") or "")
            tid = self.safe("close", c.on_close, fields, msg_id, now_ms, still_open, self.regime())
            if tid:
                log.info("CLOSED %s %s reason=%s — post-exit watch", tid, tsym, fields.get("exit_reason"))

    # polling
    def snapshot_all(self, now_ms: int) -> None:
        seen = set()
        regime = self.regime()
        for key in list(self.r.scan_iter(match=f"{POSITION_OPEN_PREFIX}*", count=500)):
            pos = load_json_dict(self.r, key)
            if not pos or "trade_id" not in pos:
                continue
            tid, tsym, sym = str(pos["trade_id"]), str(pos.get("tradingsymbol") or ""), str(pos.get("symbol") or "")
            seen.add(tid)
            if self.safe("position", self.ctrl.on_position, pos, now_ms, regime):
                log.info("TRACK %s %s entry=%s", tid, tsym, pos.get("entry_premium"))
            t = self.safe("trade", self.ctrl.db.trade, tid)
            if t and t["status"] != OPEN:
                continue                       # already closed in the journal: no in-trade snapshots
            docs = market_docs(self.r, sym, tsym)
            row = build_snapshot(now_ms, IN_TRADE, docs, self.max_age_ms)
            self.safe("snapshot", self.ctrl.on_snapshot, tid, tsym, row, snapshot_extra(docs))
            self.safe("tsl", self.ctrl.on_tsl, tid, load_json_dict(self.r, f"{TSL_STATE_PREFIX}{tid}"), now_ms)
        for t in self.safe("open_trades", self.ctrl.db.trades_by_status, OPEN, CLOSED) or []:
            tid = t["trade_id"]
            if t["status"] == CLOSED:
                if (t["post_exit_until_ms"] or 0) > now_ms:
                    docs = market_docs(self.r, t["symbol"] or "", t["tradingsymbol"] or "")
                    self.safe("snapshot", self.ctrl.on_snapshot, tid, t["tradingsymbol"],
                              build_snapshot(now_ms, POST_EXIT, docs, self.max_age_ms), None)
                continue
            if tid in seen:
                self.missing_since.pop(tid, None)
                continue
            since = self.missing_since.setdefault(tid, now_ms)
            if now_ms - since > VANISH_SEC * 1000 and tid not in self.vanished_logged:
                self.vanished_logged.add(tid)
                self.safe("dq", self.ctrl.dq, tid, "POSITION_VANISHED",
                          f"position gone for {VANISH_SEC:.0f}s without a md:journal close", now_ms, now_ms, "ERROR")
                log.warning("POSITION_VANISHED %s", tid)

    def finalize_due(self, now_ms: int) -> None:
        for tid in self.safe("due", self.ctrl.due_for_finalize, now_ms) or []:
            rep = self.safe("finalize", self.ctrl.finalize, tid, now_ms)
            if not rep:
                continue
            self.r.set(f"{REPORT_PREFIX}{tid}", json.dumps(rep, separators=(",", ":"), default=str), ex=7 * 86400)
            a = rep.get("actual") or {}
            b = rep.get("better_alternative") or {}
            self.r.xadd(S_LEARNING, {
                "trade_id": tid, "tradingsymbol": str(rep.get("tradingsymbol") or ""),
                "net_pct": str(a.get("net_pct") or ""), "mfe_pct": str(a.get("mfe_pct") or ""),
                "mfe_capture": str(a.get("mfe_capture") or ""), "exit_reason": str(a.get("exit_reason") or ""),
                "best_policy": str(b.get("policy") or ""), "best_policy_net_pct": str(b.get("hypothetical_net_pct") or ""),
                "missed_upside_pct": str((rep.get("post_exit") or {}).get("missed_upside_pct") or ""),
                "learning_ok": str(int(bool(rep.get("learning_ok")))), "dq_issues": str(len(rep.get("data_quality") or [])),
                "ts_ms": str(now_ms)}, maxlen=OUT_MAXLEN, approximate=True)
            log.info("FINAL %s net=%s%% capture=%s best=%s dq=%s", tid, a.get("net_pct"), a.get("mfe_capture"),
                     b.get("policy"), len(rep.get("data_quality") or []))

    def learn(self, now_ms: int) -> Optional[dict]:
        out = self.safe("learn", self.ctrl.learn, now_ms)
        if out:
            self.r.set(EXIT_PROB_KEY, json.dumps(out, separators=(",", ":"), default=str))
            self.r.set(RECS_KEY, json.dumps(out["recommendations"], separators=(",", ":"), default=str))
            log.info("LEARN trades=%s recs=%s", out["trades"], [(x["candidate"], x["scope"], x["status"])
                                                                for x in out["recommendations"]])
        return out

    def heartbeat(self, now_ms: int, last_learn_ms: int) -> None:
        open_n = len(self.safe("hb", self.ctrl.db.trades_by_status, OPEN) or [])
        watch_n = len(self.safe("hb", self.ctrl.db.trades_by_status, CLOSED) or [])
        self.r.set(HEARTBEAT_KEY, json.dumps({
            "ts_ms": now_ms, "open_trades": open_n, "post_exit_watch": watch_n, "db_path": self.cfg.db_path,
            "db_errors": self.db_errors, "last_learn_ms": last_learn_ms, "model_version": self.ctrl.model_version,
            "policies": [p.name for p in self.ctrl.policies]}, separators=(",", ":")))


def run(cfg: JC.EngineConfig) -> None:
    r = redis.from_url(REDIS_URL, decode_responses=True)
    db = JournalDB(cfg.db_path)
    ctrl = JournalController(db, cfg, cost_fn, os.getenv("JOURNAL_EOD_HHMM", "15:20"), params_snapshot)
    eng = Engine(r, ctrl, cfg)
    streams = {s: ">" for s in (S_ICARE, S_FILL, S_EXIT_REQ, S_EXIT_FILL, S_JOURNAL)}
    for s in streams:
        ensure_group(r, s)
    log.info("START db=%s snapshot_sec=%s post_exit_min=%s policies=%s profit_lock=%s",
             cfg.db_path, cfg.snapshot_sec, cfg.post_exit_min, [p.name for p in ctrl.policies], cfg.profit_lock_enabled)
    last_snap, last_learn, last_learn_ms = 0.0, 0.0, 0
    while True:
        resp = r.xreadgroup(groupname=GROUP, consumername=CONSUMER, streams=streams, count=200,
                            block=int(cfg.snapshot_sec * 1000))
        now_ms = int(time.time() * 1000)
        for stream, msgs in resp or []:
            ids = []
            for msg_id, fields in msgs:
                ids.append(msg_id)
                eng.handle(stream, msg_id, fields, now_ms)
            if ids:
                r.xack(stream, GROUP, *ids)
        if time.time() - last_snap >= cfg.snapshot_sec:
            eng.snapshot_all(now_ms)
            eng.finalize_due(now_ms)
            eng.heartbeat(now_ms, last_learn_ms)
            last_snap = time.time()
        if time.time() - last_learn >= LEARN_SEC:
            eng.learn(now_ms)
            last_learn, last_learn_ms = time.time(), now_ms


def cli(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Module 20 trade journal engine")
    ap.add_argument("--list", action="store_true", help="list parameter recommendations")
    ap.add_argument("--paper", metavar="REC_ID")
    ap.add_argument("--approve", metavar="REC_ID")
    ap.add_argument("--reject", metavar="REC_ID")
    ap.add_argument("--by", default="")
    ap.add_argument("--note", default="")
    ap.add_argument("--override", action="store_true", help="approve without positive paper evidence (recorded)")
    ap.add_argument("--report", metavar="TRADE_ID")
    ap.add_argument("--learn", action="store_true")
    ap.add_argument("--export", metavar="DIR")
    ap.add_argument("--backtest", action="store_true",
                    help="show the Fyers backtest evidence (read-only, never applied)")
    ap.add_argument("--all", action="store_true", help="with --backtest: every status, not only VALIDATED")
    a = ap.parse_args(argv)
    cfg = JC.from_env()
    if a.backtest:
        from app.journal_engine import backtest_evidence as BE
        ev = BE.load(BE.default_path(cfg.db_path), None if a.all else "VALIDATED")
        print(BE.render(ev, limit=1000 if a.all else 20))
        if not any((a.list, a.paper, a.approve, a.reject, a.report, a.learn, a.export)):
            return 0 if ev.get("available") else 1
    if not any((a.list, a.paper, a.approve, a.reject, a.report, a.learn, a.export)):
        run(cfg)
        return 0
    db = JournalDB(cfg.db_path)
    ctrl = JournalController(db, cfg, cost_fn, os.getenv("JOURNAL_EOD_HHMM", "15:20"), params_snapshot)
    now_ms = int(time.time() * 1000)
    if a.export:
        print(json.dumps(db.export_csv(a.export), indent=2))
    if a.learn:
        print(json.dumps(ctrl.learn(now_ms), indent=2, default=str))
    if a.report:
        t, o = db.trade(a.report), db.outcome(a.report)
        if not t or not o:
            print(f"no analysed trade {a.report}")
            return 1
        from app.journal_engine.report import build_report
        print(render_text(build_report(t, o, db.counterfactuals(a.report), db.snapshots(a.report),
                                       [decode(e) for e in db.events(a.report)])))
    for rid, action in ((a.paper, "paper"), (a.approve, "approve"), (a.reject, "reject")):
        if not rid:
            continue
        try:
            rec = ctrl.act(rid, action, a.by, now_ms, a.note, a.override)
        except ValueError as e:
            print(f"refused: {e}")
            return 2
        print(f"{rid}: {rec['status']} by {a.by} (not applied — change the setting manually if desired)")
        try:
            redis.from_url(REDIS_URL, decode_responses=True).xadd(S_RECS, {
                "rec_id": rid, "status": rec["status"], "by": a.by, "note": a.note, "override": str(int(a.override)),
                "ts_ms": str(now_ms)}, maxlen=10000, approximate=True)
        except Exception as e:                                   # the decision is in SQLite either way
            print(f"(redis audit not published: {e})")
    if a.list:
        for rec in db.recommendations():
            print(f"{rec['rec_id']}  {rec['status']:<22} {rec['scope']:<30} {rec['candidate']} vs {rec['baseline']}  "
                  f"n={rec['sample_size']} holdout={rec['holdout_n']} benefit={rec['expected_net_benefit_pct']}")
            print(f"    {rec['text']}")
    return 0


if __name__ == "__main__":
    sys.exit(cli())
