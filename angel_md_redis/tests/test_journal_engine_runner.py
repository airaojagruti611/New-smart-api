"""Module 20 runner (run_journal_engine.py) on an in-memory Redis + in-memory SQLite."""

from __future__ import annotations

import fnmatch
import json
import os
import tempfile
import unittest
from unittest import mock

import run_journal_engine as rje
from app.journal_engine.config import EngineConfig
from app.journal_engine.controller import CLOSED, FINAL, OPEN, JournalController
from app.journal_engine.database import JournalDB
from app.trade_journal import PaperPosition

T0 = 1_800_000_000_000


class FakeRedis:
    def __init__(self):
        self.kv, self.streams = {}, {}

    def get(self, k):
        return self.kv.get(k)

    def set(self, k, v, **kw):
        self.kv[k] = v
        return True

    def delete(self, k):
        self.kv.pop(k, None)

    def incr(self, k):
        self.kv[k] = str(int(self.kv.get(k) or 0) + 1)

    def scan_iter(self, match="*", count=None):
        return [k for k in list(self.kv) if fnmatch.fnmatch(k, match)]

    def xadd(self, k, fields, maxlen=None, approximate=True):
        self.streams.setdefault(k, []).append((f"{T0 + len(self.streams.get(k, []))}-0", dict(fields)))


def mk_engine(r):
    cfg = EngineConfig(db_path=":memory:", post_exit_min=0.05, post_exit_eod_hhmm="23:59", min_samples=5)
    ctrl = JournalController(JournalDB(":memory:"), cfg, rje.cost_fn, "23:59", rje.params_snapshot)
    return rje.Engine(r, ctrl, cfg)


def put_position(r, tid="X-1", tsym="XCE"):
    p = PaperPosition(tid, "X", tsym, "CE", 100, 1, 50, 50, 100.0, T0, 90, 200, T0 + 3_600_000, None,
                      context={"market_phase": "TREND"}, exec_mode="shadow")
    r.set(f"md:position:open:{tsym}", json.dumps(p.to_dict()))


def quote(r, tsym, bid, ts):
    r.set(f"md:bidask:latest:{tsym}", json.dumps({"bid": bid, "ask": bid + 0.5, "recv_ts_ms": ts, "depth": 900}))


class TestRunner(unittest.TestCase):
    def test_lifecycle_through_redis(self):
        r = FakeRedis()
        e = mk_engine(r)
        put_position(r)
        r.set("md:regime:latest", json.dumps({"regime": "TRENDING"}))
        r.set("md:tsl:state:X-1", json.dumps({"trade_id": "X-1", "stop": 90.0, "tsl_rule": "", "activated": False}))
        for i, b in enumerate([105, 120, 112]):
            ts = T0 + (i + 1) * 2000
            quote(r, "XCE", b, ts)
            e.snapshot_all(ts)
        db = e.ctrl.db
        t = db.trade("X-1")
        self.assertEqual((t["status"], t["regime"]), (OPEN, "TRENDING"))
        self.assertEqual(len(db.snapshots("X-1")), 3)
        self.assertEqual(len(db.events("X-1", "TSL_ADJUST")), 1)
        # journal closes the trade (position gone)
        r.delete("md:position:open:XCE")
        rec = {"trade_id": "X-1", "tradingsymbol": "XCE", "symbol": "X", "qty": "50", "entry_premium": "100",
               "exit_premium": "112", "exit_ts_ms": str(T0 + 7000), "exit_reason": "TIME", "pnl": "560",
               "gross_pnl": "600", "charges": "40", "max_premium": "121", "max_premium_ts_ms": str(T0 + 4500)}
        e.handle(rje.S_JOURNAL, f"{T0 + 7000}-0", rec, T0 + 7000)
        self.assertEqual(db.trade("X-1")["status"], CLOSED)
        quote(r, "XCE", 125, T0 + 8000)
        e.snapshot_all(T0 + 8000)                                   # post-exit observation
        self.assertEqual(db.snapshots("X-1")[-1]["phase"], "POST_EXIT")
        e.finalize_due(T0 + 7000 + 10_000)
        self.assertEqual(db.trade("X-1")["status"], FINAL)
        rep = json.loads(r.kv["md:journal:report:X-1"])
        self.assertEqual(rep["actual"]["peak_premium"], 121.0)      # journal mark between snapshots
        self.assertEqual(r.streams[rje.S_LEARNING][0][1]["trade_id"], "X-1")
        out = e.learn(T0 + 10 ** 6)
        self.assertEqual(out["trades"], 1)
        self.assertIn(rje.EXIT_PROB_KEY, r.kv)
        e.heartbeat(T0 + 10 ** 6, T0 + 10 ** 6)
        self.assertEqual(json.loads(r.kv[rje.HEARTBEAT_KEY])["open_trades"], 0)

    def test_partial_close_keeps_trade_open_and_vanished_position_logged(self):
        r = FakeRedis()
        e = mk_engine(r)
        put_position(r)
        quote(r, "XCE", 101, T0 + 1000)
        e.snapshot_all(T0 + 1000)
        e.handle(rje.S_JOURNAL, "1-0", {"trade_id": "X-1", "tradingsymbol": "XCE", "qty": "25", "exit_premium": "101",
                                        "exit_ts_ms": str(T0 + 2000), "pnl": "1"}, T0 + 2000)
        self.assertEqual(e.ctrl.db.trade("X-1")["status"], OPEN)   # position still open: partial
        r.delete("md:position:open:XCE")
        e.snapshot_all(T0 + 3000)
        e.snapshot_all(T0 + 3000 + int(rje.VANISH_SEC * 1000) + 1)
        self.assertIn("POSITION_VANISHED", {d["check_name"] for d in e.ctrl.db.dq("X-1")})

    def test_db_errors_are_logged_not_fatal(self):
        r = FakeRedis()
        e = mk_engine(r)
        e.ctrl.db.conn.close()
        put_position(r)
        e.snapshot_all(T0)
        self.assertGreater(e.db_errors, 0)
        self.assertGreater(int(r.kv[rje.DB_ERRORS_KEY]), 0)

    def test_cli_list_export_and_refusals(self):
        with tempfile.TemporaryDirectory() as d:
            dbp = os.path.join(d, "j.sqlite3")
            with mock.patch.dict(os.environ, {"JE_DB_PATH": dbp}):
                self.assertEqual(rje.cli(["--list", "--export", os.path.join(d, "csv")]), 0)
                self.assertTrue(os.path.exists(os.path.join(d, "csv", "trades.csv")))
                self.assertEqual(rje.cli(["--report", "nope"]), 1)
                self.assertEqual(rje.cli(["--approve", "nope", "--by", "jag"]), 2)     # refused, nothing applied


if __name__ == "__main__":
    unittest.main()
