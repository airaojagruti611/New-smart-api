"""Module 20 — AI trade journal engine: path, replay, probabilities, recommendations, DB, controller."""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import unittest

from app.journal_engine import data_quality as DQ
from app.journal_engine import exit_probability as EP
from app.journal_engine import recommendation as RC
from app.journal_engine.config import EngineConfig
from app.journal_engine.controller import CLOSED, FINAL, OPEN, JournalController, build_policies
from app.journal_engine.database import JournalDB
from app.journal_engine.exit_replay import (ExitPolicy, ReplayResult, TradePath, compare_policies, evaluate,
                                            parse_policies, profit_lock_policy, replay, trail_stop)
from app.journal_engine.path import (IN_TRADE, POST_EXIT, PathPoint, build_snapshot, excursions,
                                     merge_journal_marks, post_exit_analysis)
from app.journal_engine.report import build_report, premium_summary, render_text
from app.trade_journal import PaperPosition, close_position, mark

T0 = 1_800_000_000_000
A = ExitPolicy("A_SL10_TSL8", sl_pct=10, trail_pct=8)
B = ExitPolicy("B_SL10_TSL12", sl_pct=10, trail_pct=12)


def path(*bids, step_ms=1000, start=T0, phase=IN_TRADE, strong=None):
    return tuple(PathPoint(start + (i + 1) * step_ms, b, phase=phase, strong=strong) for i, b in enumerate(bids))


def tp(bids, entry=100.0, qty=50.0, lot=50.0, tid="T", time_stop=None, regime="", strong=None, start=T0):
    return TradePath(tid, entry, start, qty, lot, path(*bids, strong=strong, start=start), time_stop, regime)


class TestStopLevels(unittest.TestCase):
    def test_spec_table(self):
        """Spec §3: entry 100, fixed SL 10 %: trailing 8 % / 12 % stops for highs 110 / 140 / 200."""
        for high, s8, s12 in ((110, 101.20, 96.80), (140, 128.80, 123.20), (200, 184.00, 176.00)):
            self.assertAlmostEqual(trail_stop(high, 100, 10, 8), s8)
            self.assertAlmostEqual(trail_stop(high, 100, 10, 12), s12)
        self.assertAlmostEqual(trail_stop(100, 100, 10, 12), 90.0)      # fixed SL ₹90 floor (12 % of 100 = 88)

    def test_activation_threshold_and_ratchet(self):
        self.assertEqual(trail_stop(105, 100, 10, 8, activate_pct=10), 90.0)    # trail not active yet
        self.assertAlmostEqual(trail_stop(110, 100, 10, 8, activate_pct=10), 101.2)
        self.assertEqual(trail_stop(100, 100, 10, 8, prev_stop=101.2), 101.2)    # never lowers

    def test_parse_policies(self):
        ps = parse_policies("A:10:8:0;B:10:12:0:50;C:15:-:0")
        self.assertEqual([p.name for p in ps], ["A", "B", "C"])
        self.assertEqual(ps[1].target_pct, 50.0)
        self.assertIsNone(ps[2].trail_pct)


class TestReplay(unittest.TestCase):
    def test_same_path_two_trails(self):
        t = tp([110, 140, 125, 160, 200, 170, 150])
        a, b = replay(t, A), replay(t, B)
        self.assertEqual((a.exit_px, a.exit_reason), (125, "TRAILING_STOP"))   # 125 <= 128.8
        self.assertEqual((b.exit_px, b.exit_reason), (170, "TRAILING_STOP"))   # 125 > 123.2, 170 <= 176
        self.assertAlmostEqual(a.gross_pct, 25.0)
        self.assertAlmostEqual(b.gross_pct, 70.0)
        self.assertAlmostEqual(a.mfe_held_pct, 40.0)
        self.assertAlmostEqual(a.path_max_pct, 100.0)
        self.assertAlmostEqual(b.capture_ratio, 0.7)
        m, _ = compare_policies([t], [A, B])
        self.assertEqual(m["A_SL10_TSL8"]["big_winners_cut_short"], 1)
        self.assertEqual(m["B_SL10_TSL12"]["big_winners_cut_short"], 1)   # 70 % < 100 % too

    def test_fixed_stop_gap_fill_slippage_and_costs(self):
        r = replay(tp([97, 85, 120]), B, slippage_pct=1.0, cost_fn=lambda s, t, o: 20.0)
        self.assertEqual(r.exit_reason, "FIXED_SL")
        self.assertAlmostEqual(r.exit_px, 84.15)                 # gap through ₹90 fills at the bid less 1 %
        self.assertAlmostEqual(r.costs, 40.0)                    # entry + one exit order
        self.assertAlmostEqual(r.net_pnl, round((84.15 - 100) * 50 - 40, 2))

    def test_time_stop_and_censored(self):
        r = replay(tp([101, 102, 103], time_stop=T0 + 2000), B)
        self.assertEqual((r.exit_reason, r.exit_px), ("TIME", 102))
        c = replay(tp([101, 102]), B)
        self.assertTrue(c.censored)
        self.assertEqual(c.exit_reason, "PATH_END")

    def test_no_lookahead_stale_points_skipped(self):
        pts = (PathPoint(T0 + 1000, 80.0, stale=True), PathPoint(T0 + 2000, 105.0))
        r = replay(TradePath("S", 100.0, T0, 50, 50, pts), B)
        self.assertTrue(r.censored)                              # the stale 80 never triggered the SL

    def test_profit_lock_runner_split(self):
        pl = profit_lock_policy("PL", 10, 12, 40, 8, 12, 0.5)
        t = tp([120, 145, 150, 136, 150, 200, 175], qty=100, lot=50, strong=True)
        r = replay(t, pl)
        self.assertEqual(len(r.legs), 2)
        lock, runner = r.legs
        self.assertEqual((lock.qty, lock.exit_px), (50, 136))   # 150 x 0.92 = 138 -> exits at 136
        self.assertEqual((runner.qty, runner.exit_px), (50, 175))  # strong: 12 % of 200 = 176
        self.assertAlmostEqual(r.exit_px, 155.5)

    def test_profit_lock_weak_trend_tightens_and_one_lot_cannot_split(self):
        pl = profit_lock_policy("PL", 10, 12, 40, 8, 12, 0.5)
        r = replay(tp([145, 150, 137], qty=50, lot=50, strong=False), pl)
        self.assertIn("PARTIAL_UNAVAILABLE", r.flags)
        self.assertEqual(len(r.legs), 1)
        self.assertEqual(r.exit_px, 137)                         # weak runner trails at 8 %: 138
        self.assertFalse(build_policies(EngineConfig())[-1].is_profit_lock)   # default off
        self.assertTrue(build_policies(EngineConfig(profit_lock_enabled=True))[-1].is_profit_lock)

    def test_evaluate_metrics(self):
        rs = [replay(tp(b, tid=f"T{i}", start=T0 + i * 10 ** 7), B)
              for i, b in enumerate([[85], [89], [130, 110], [200, 150], [95, 80]])]
        m = evaluate(rs)
        self.assertEqual(m["n"], 5)
        self.assertEqual(m["worst_losing_streak"], 2)
        self.assertAlmostEqual(m["win_rate"], 0.4)
        self.assertAlmostEqual(m["max_drawdown_pct"], -26.0)    # -15, -11 then +10, +50, -20
        self.assertEqual(m["profit_to_loss"], 0)
        self.assertIn("UNKNOWN", m["by_regime"])


class TestPath(unittest.TestCase):
    def test_excursions_with_timestamps(self):
        pts = path(103, 96, 120, 110)
        e = excursions(pts, 100, T0)
        self.assertEqual((e["max_premium"], e["max_premium_ts_ms"]), (120, T0 + 3000))
        self.assertEqual((e["min_premium"], e["min_premium_ts_ms"]), (96, T0 + 2000))
        self.assertAlmostEqual(e["mfe_pct"], 20.0)
        self.assertAlmostEqual(e["mae_pct"], -4.0)
        m = merge_journal_marks(e, {"max_premium": 125, "max_premium_ts_ms": T0 + 3500}, 100, T0)
        self.assertEqual((m["max_premium"], m["max_premium_ts_ms"]), (125, T0 + 3500))

    def test_post_exit(self):
        pts = path(150, 190, 120, start=T0 + 60_000, phase=POST_EXIT)
        p = post_exit_analysis(pts, 145, T0 + 60_000, 100)
        self.assertEqual(p["post_exit_max"], 190)
        self.assertAlmostEqual(p["missed_upside_entry_pct"], 45.0)
        self.assertEqual(post_exit_analysis((), 145, T0, 100)["post_exit_available"], 0)

    def test_snapshot_as_known_with_staleness(self):
        docs = {"bidask": {"bid": "10", "ask": "10.5", "recv_ts_ms": str(T0 - 1000), "bid_depth5": "1,2,3"},
                "greeks": {"delta": 0.5, "iv": 20, "phase": "ACCUMULATION"}, "tsl": {"trend_strength": "STRONG"},
                "regime": {"regime": "TRENDING"}}
        s = build_snapshot(T0, IN_TRADE, docs, 30_000)
        self.assertEqual((s["bid"], s["stale"], s["quote_age_ms"], s["trend_strong"]), (10.0, 0, 1000, 1))
        self.assertEqual((s["regime"], s["bid_depth5"]), ("TRENDING", "1,2,3"))
        self.assertEqual(build_snapshot(T0 + 60_000, IN_TRADE, docs, 30_000)["stale"], 1)
        self.assertEqual(build_snapshot(T0, IN_TRADE, {}, 30_000)["stale"], 1)

    def test_trade_journal_records_high_low_times(self):
        pos = PaperPosition("X-1", "X", "XCE", "CE", 1, 1, 50, 50, 100.0, T0, 90, 150, T0 + 10 ** 6, None,
                            max_premium=100.0, min_premium=100.0, max_premium_ts_ms=T0, min_premium_ts_ms=T0)
        pos = mark(mark(mark(pos, 120, T0 + 5000), 95, T0 + 9000), 110, T0 + 12000)
        rec = close_position(pos, 110, T0 + 13000, "TIME")
        self.assertEqual((rec["max_premium"], rec["max_premium_ts_ms"]), (120, T0 + 5000))
        self.assertEqual((rec["min_premium"], rec["min_premium_ts_ms"]), (95, T0 + 9000))
        self.assertEqual(mark(pos, 130).max_premium_ts_ms, T0 + 5000)   # no time given: kept


class TestProbabilities(unittest.TestCase):
    def test_labels_target_before_stop(self):
        t = tp([95, 89, 125])                     # touches ₹90 SL before +20 %
        r = replay(t, B)
        lab = EP.label_trade(t, B, r, (20, 40))
        self.assertEqual(lab["before_stop"]["20"], 0)
        self.assertEqual(lab["hit_fixed_stop"], 1)
        t2 = tp([125, 141, 120])
        lab2 = EP.label_trade(t2, A, replay(t2, A), (20, 40, 100))
        self.assertEqual((lab2["before_stop"]["20"], lab2["before_stop"]["40"], lab2["before_stop"]["100"]), (1, 1, 0))
        self.assertEqual(lab2["meaningful_profit"], 1)
        self.assertEqual(lab2["reversal"], 1)       # 41 % open profit, exited at ~20 %

    def test_spec_100_trades_90_reached_40(self):
        """Spec §4: 90 of 100 reach +40 % — P is reported WITH the losers' cost and the CI."""
        paths = [tp([141, 150, 120], tid=f"W{i}") for i in range(90)] + [tp([85], tid=f"L{i}") for i in range(10)]
        labels = [EP.label_trade(t, A, replay(t, A), (20, 40, 60, 100)) for t in paths]
        est = EP.estimate(labels, (20, 40, 60, 100), 30)
        self.assertAlmostEqual(est["p_before_stop"]["40"]["p"], 0.9)
        self.assertTrue(est["p_before_stop"]["40"]["ci_lo"] < 0.9 < est["p_before_stop"]["40"]["ci_hi"])
        self.assertAlmostEqual(est["p_hit_fixed_stop"]["p"], 0.1)
        self.assertLess(est["downside_p10_pct"], 0)
        self.assertTrue(est["sufficient"])

    def test_exceptional_share_and_sample_guard(self):
        paths = [tp([90.5, 101], tid=f"S{i}") for i in range(9)] + [tp([150, 250, 230], tid="BIG")]
        labels = [EP.label_trade(t, B, replay(t, B), (20, 100)) for t in paths]
        est = EP.estimate(labels, (20, 100), 30)
        self.assertFalse(est["sufficient"])
        self.assertEqual(est["exceptional_paths"], 1)
        self.assertGreater(est["exceptional_pnl_share"], 0.9)

    def test_conditional_bucket_fallback_and_no_lookahead(self):
        labs = []
        for i in range(40):
            lab = {"trade_id": f"T{i}", "policy": "B", "context": {"market_phase": "TREND" if i < 35 else "CHOP"},
                   "hit_fixed_stop": 0, "reach": {"20": 1}, "before_stop": {"20": 1}, "meaningful_profit": 1,
                   "reversal": 0, "preserved": 1, "exceptional": 0, "net_pct": 5.0, "net_pnl": 100.0,
                   "path_max_pct": 30.0, "censored": 0}
            labs.append(lab)
        k, est = EP.conditional_estimate(labs, {"market_phase": "trend"}, ("market_phase",), (20,), 30)
        self.assertEqual((k, est["n"]), ("market_phase=TREND", 35))
        k, est = EP.conditional_estimate(labs, {"market_phase": "chop"}, ("market_phase",), (20,), 30)
        self.assertEqual((k, est["n"], est["sufficient"]), ("ALL", 40, True))
        closed = {f"T{i}": T0 + i for i in range(40)}
        _, est = EP.predict_at_entry(labs, T0 + 10, {}, ("market_phase",), (20,), 30, closed)
        self.assertEqual(est["n"], 10)                          # only trades closed before entry

    def test_calibration(self):
        c = EP.calibration([(0.9, 1)] * 9 + [(0.9, 0)] + [(0.1, 0)] * 10)
        self.assertEqual(c["n"], 20)
        self.assertAlmostEqual(c["brier"], round((0.01 * 9 + 0.81 + 0.01 * 10) / 20, 4))
        self.assertAlmostEqual(c["ece"], 0.05)                  # the 0.1 bin observed 0

    def test_wilson(self):
        lo, hi = EP.wilson(0, 10)
        self.assertEqual(lo, 0.0)
        self.assertTrue(0.25 < hi < 0.35)


def _rr(tid, pol, net, ts):
    return ReplayResult(tid, pol, 100, 50, 100 + net, ts, "X", (), net * 50, 0, net * 50, net, net, max(net, 0),
                        max(net, 0), None, False, (), "", ts)


class TestRecommendation(unittest.TestCase):
    def series(self, n, edge, noise=3.0):
        base, cand = [], []
        for i in range(n):
            b = (i % 7) - 3.0
            base.append(_rr(f"T{i}", "A", b, T0 + i))
            cand.append(_rr(f"T{i}", "B", b + edge + (noise if i % 2 else -noise) * 0.1, T0 + i))
        return cand, base

    def test_validated_when_better_out_of_sample(self):
        cand, base = self.series(200, 2.0)
        v = RC.validate_candidate("B", "A", cand, base, 0.3, 30, 0.5, 10, 4)
        self.assertEqual((v["status"], v["action"], v["evidence_strength"]), (RC.VALIDATED, "paper test", "sufficient"))
        self.assertEqual(v["holdout_n"], 60)
        self.assertIn("Evidence strength: sufficient. Recommended action: paper test.", v["text"])
        self.assertEqual(v["walk_forward"]["folds"], 4)

    def test_reject_and_insufficient(self):
        cand, base = self.series(200, -2.0)
        self.assertEqual(RC.validate_candidate("B", "A", cand, base, 0.3, 30, 0.5, 10, 4)["status"], RC.REJECTED)
        cand, base = self.series(20, 2.0)
        v = RC.validate_candidate("B", "A", cand, base, 0.3, 30, 0.5, 10, 4)
        self.assertEqual((v["status"], v["action"]), (RC.INSUFFICIENT, "keep collecting"))

    def test_single_trade_never_validates(self):
        cand, base = self.series(1, 50.0)
        self.assertEqual(RC.validate_candidate("B", "A", cand, base, 0.3, 30, 0.5, 10, 4)["status"], RC.INSUFFICIENT)

    def test_transitions_need_human_and_paper(self):
        rec = {"rec_id": "R", "status": RC.VALIDATED}
        with self.assertRaises(ValueError):
            RC.transition(rec, RC.APPROVED, "jag", T0)               # must paper test first
        with self.assertRaises(ValueError):
            RC.transition(rec, RC.PAPER_TESTING, "system", T0)       # human only
        p = RC.transition(rec, RC.PAPER_TESTING, "jag", T0, "start")
        self.assertEqual(p["paper_started_ms"], T0)
        with self.assertRaises(ValueError):
            RC.transition(p, RC.APPROVED, "jag", T0 + 1, paper={"paper_ok": False})
        ok = RC.transition(p, RC.APPROVED, "jag", T0 + 1, "go", paper={"paper_ok": True})
        self.assertEqual((ok["status"], ok["approved_by"], ok["applied"]), (RC.APPROVED, "jag", 0))
        self.assertEqual([h["to"] for h in ok["history"]], [RC.PAPER_TESTING, RC.APPROVED])
        ov = RC.transition(p, RC.APPROVED, "jag", T0 + 1, "override", paper={"paper_ok": False}, override=True)
        self.assertEqual(ov["approval_override"], 1)


class TestDatabase(unittest.TestCase):
    def test_append_only_snapshots_and_never_applied(self):
        db = JournalDB(":memory:")
        db.add_snapshot("T", "XCE", {"ts_ms": T0, "phase": IN_TRADE, "bid": 10.0})
        with self.assertRaises(sqlite3.DatabaseError):
            db.conn.execute("UPDATE trade_market_snapshots SET bid = 11")
        with self.assertRaises(sqlite3.DatabaseError):
            db.conn.execute("DELETE FROM trade_market_snapshots")
        with self.assertRaises(sqlite3.IntegrityError):
            db.conn.execute("INSERT INTO parameter_recommendations (rec_id, applied) VALUES ('x', 1)")
        self.assertTrue(db.add_event("T", T0, "FILL", "exec", {"a": 1}, "E1"))
        self.assertFalse(db.add_event("T", T0, "FILL", "exec", {"a": 1}, "E1"))   # duplicate delivery
        with tempfile.TemporaryDirectory() as d:
            counts = db.export_csv(d)
            self.assertEqual(counts["trade_market_snapshots"], 1)
            self.assertTrue(os.path.exists(os.path.join(d, "journal_data_quality.csv")))

    def test_data_quality(self):
        trade = {"tradingsymbol": "XCE", "entry_ts_ms": T0, "exit_ts_ms": T0 + 60_000, "entry_premium": 120,
                 "qty": 100, "exit_qty": 50}
        snaps = [{"ts_ms": T0 + 20_000, "phase": IN_TRADE, "bid": 100, "ask": 101, "stale": 1},
                 {"ts_ms": T0 + 50_000, "phase": IN_TRADE, "bid": None, "tradingsymbol": "YCE"}]
        checks = {i["check"] for i in DQ.check_trade(trade, snaps, [], 10)}
        self.assertTrue({"MISSING_ENTRY_SNAPSHOT", "SNAPSHOT_GAP", "STALE_QUOTES", "MISSING_BID",
                         "CONTRACT_MISMATCH", "EXIT_QTY_MISMATCH"} <= checks)
        self.assertFalse(DQ.usable_for_learning(DQ.check_trade(trade, [], [], 10)))


class TestReport(unittest.TestCase):
    def test_spec_example(self):
        s = premium_summary(100, 165, 145)
        self.assertAlmostEqual(s["gross_premium_return_pct"], 45.0)
        self.assertAlmostEqual(s["mfe_pct"], 65.0)
        self.assertAlmostEqual(s["mfe_capture"], 0.6923)
        self.assertAlmostEqual(s["giveback_pct_of_entry"], 20.0)


def pos_doc(tid="X-1", tsym="XCE", entry=100.0, qty=50.0, ts=T0, **kw):
    d = PaperPosition(tid, "X", tsym, "CE", 1, int(qty // 50), 50, qty, entry, ts, 90, 200, ts + 3_600_000, None,
                      context={"market_phase": "TREND", "exec_trade_id": ""}, exec_mode="shadow").to_dict()
    d.update(kw)
    return d


def close_rec(tid, tsym, entry, exit_px, qty, ts, reason="TRAILING_STOP", **kw):
    gross = (exit_px - entry) * qty
    d = {"trade_id": tid, "tradingsymbol": tsym, "symbol": "X", "qty": qty, "entry_premium": entry,
         "exit_premium": exit_px, "exit_ts_ms": ts, "exit_reason": reason, "pnl": gross - 40, "gross_pnl": gross,
         "charges": 40, "entry_ts_ms": T0, "lot_size": 50}
    d.update(kw)
    return d


class TestController(unittest.TestCase):
    def setUp(self):
        self.cfg = EngineConfig(db_path=":memory:", post_exit_min=1.0, min_samples=5, min_holdout=10,
                                post_exit_eod_hhmm="23:59")
        self.db = JournalDB(":memory:")
        self.c = JournalController(self.db, self.cfg, lambda s, t, o: 20.0, "23:59",
                                   lambda: {"TSL_MODE": "shadow", "tsl_rule": "rule"})

    def run_trade(self, tid, bids, exit_px, start, post=(), reason="TRAILING_STOP"):
        tsym = f"{tid}CE"
        self.c.on_signal({"status": "APPROVED", "tradingsymbol": tsym, "ts_ms": str(start - 1000)}, f"{start}-0", start)
        self.assertTrue(self.c.on_position(pos_doc(tid, tsym, ts=start), start, "TRENDING"))
        self.assertFalse(self.c.on_position(pos_doc(tid, tsym, ts=start), start, "TRENDING"))
        ts = start
        for i, b in enumerate(bids):
            ts = start + (i + 1) * 2000
            self.c.on_snapshot(tid, tsym, {"ts_ms": ts, "phase": IN_TRADE, "bid": b, "ask": b + 0.5, "stale": 0,
                                           "iv": 20 - i * 0.1, "spread_pct": 0.5})
            self.c.on_tsl(tid, {"trade_id": tid, "stop": round(max(90, b * 0.88), 2), "tsl_rule": "MODERATE",
                                "activated": b > 100}, ts)
        self.c.on_exit_request({"trade_id": tid, "tradingsymbol": tsym, "bid": str(exit_px), "ts_ms": str(ts)},
                               f"{ts}-1", ts)
        self.assertEqual(self.c.on_close(close_rec(tid, tsym, 100.0, exit_px, 50.0, ts, reason, entry_ts_ms=start),
                                         f"{ts}-2", ts, still_open=False), tid)
        for j, b in enumerate(post):
            self.c.on_snapshot(tid, tsym, {"ts_ms": ts + (j + 1) * 2000, "phase": POST_EXIT, "bid": b, "stale": 0})
        self.assertEqual(self.c.due_for_finalize(ts + 1000), [])
        due = ts + 61_000
        self.assertIn(tid, self.c.due_for_finalize(due))
        return self.c.finalize(tid, due)

    def test_full_lifecycle(self):
        rep = self.run_trade("T1", [110, 140, 165, 150, 148], 148.0, T0, post=[160, 190])
        t = self.db.trade("T1")
        self.assertEqual((t["status"], t["learning_ok"], t["signal_id"]), (FINAL, 1, f"{T0}-0"))
        types = [e["event_type"] for e in self.db.events("T1")]
        for ev in ("SIGNAL", "ENTRY_DECISION", "FILL", "TSL_ADJUST", "EXIT_REQUEST", "CLOSE"):
            self.assertIn(ev, types)
        adj = [json.loads(e["payload_json"]) for e in self.db.events("T1", "TSL_ADJUST")]
        self.assertEqual(adj[0]["prev_stop"], 90.0)                  # history: previous -> new stop
        self.assertEqual(adj[1]["prev_stop"], adj[0]["new_stop"])
        o = self.db.outcome("T1")
        self.assertEqual((o["max_premium"], o["max_premium_ts_ms"]), (165, T0 + 6000))
        self.assertAlmostEqual(o["gross_pct"], 48.0)
        self.assertAlmostEqual(o["missed_upside_pct"], round((190 / 148 - 1) * 100, 4))
        cf = {r["policy"]: r for r in self.db.counterfactuals("T1")}
        self.assertEqual(set(cf), {"A_SL10_TSL8", "B_SL10_TSL12"})
        self.assertEqual(cf["A_SL10_TSL8"]["exit_px"], round(150 * 0.995, 4))   # 150 <= 151.8 (165 x 0.92)
        self.assertEqual(cf["B_SL10_TSL12"]["exit_reason"], "PATH_END")          # rode into the post-exit 190
        self.assertEqual(rep["exit_cause"]["class"], "trailing stop")
        self.assertEqual(rep["fill_vs_estimate"]["trigger_bid"], 148.0)
        self.assertEqual(rep["actual"]["gross_premium_return_pct"], 48.0)
        self.assertTrue(all(h["kind"] == "HYPOTHETICAL" for h in rep["hypothetical"]))
        self.assertIn("IV_FELL", rep["exit_justification"]["deterioration_flags"])
        self.assertIn("[HYPOTHETICAL]", render_text(rep))
        self.assertIsNone(self.c.finalize("T1", T0 + 10 ** 7))         # once only
        p = self.db.parameters("T1")
        self.assertEqual(p["tsl_mode"], "shadow")

    def test_partial_closes_roll_up(self):
        c = self.c
        c.on_position(pos_doc("P1", "PCE", qty=100.0), T0, "")
        c.on_snapshot("P1", "PCE", {"ts_ms": T0 + 1000, "phase": IN_TRADE, "bid": 110, "stale": 0})
        self.assertIsNone(c.on_close(close_rec("P1", "PCE", 100, 110, 50, T0 + 2000), "m1", T0 + 2000, True))
        self.assertEqual(c.on_close(close_rec("P1", "PCE", 100, 120, 50, T0 + 3000), "m2", T0 + 3000, False), "P1")
        t = self.db.trade("P1")
        self.assertEqual((t["status"], t["exit_qty"], t["exit_premium"], t["exit_ts_ms"]), (CLOSED, 100, 115, T0 + 3000))

    def test_late_registration_excluded(self):
        self.c.on_close(close_rec("L1", "LCE", 100, 90, 50, T0 + 5000, "SL"), "m", T0 + 5000, False)
        self.c.finalize("L1", T0 + 10 ** 6)
        self.assertEqual(self.db.trade("L1")["learning_ok"], 0)
        self.assertIn("LATE_REGISTRATION", {d["check_name"] for d in self.db.dq("L1")})

    def test_learning_recommendation_and_approval(self):
        # B (12 %) keeps the trends that A (8 %) cuts on a pullback
        for i in range(40):
            start = T0 + i * 10 ** 7
            bids = [110, 130, 118, 160, 150] if i % 3 else [95, 89]
            self.run_trade(f"R{i}", bids, bids[-1], start)
        out = self.c.learn(T0 + 10 ** 9)
        self.assertEqual(out["trades"], 40)
        self.assertTrue(out["exit_probabilities"]["A_SL10_TSL8"]["sufficient"])
        recs = [r for r in out["recommendations"] if r["scope"] == "ALL"]
        self.assertEqual(len(recs), 1)
        self.assertEqual((recs[0]["candidate"], recs[0]["status"]), ("B_SL10_TSL12", RC.VALIDATED))
        preds = self.db.predictions(scored=True)
        self.assertTrue(preds)                                       # later trades were predicted at entry
        self.assertIn("before_stop_20", out["calibration"])
        rid = recs[0]["rec_id"]
        with self.assertRaises(ValueError):
            self.c.act(rid, "approve", "jag", T0 + 10 ** 9)
        self.c.act(rid, "paper", "jag", T0 + 10 ** 9, "paper run")
        with self.assertRaises(ValueError):                          # no trades after the paper start yet
            self.c.act(rid, "approve", "jag", T0 + 10 ** 9 + 1)
        rec = self.c.act(rid, "approve", "jag", T0 + 10 ** 9 + 1, "accepted", override=True)
        self.assertEqual((rec["status"], rec["approved_by"], rec["applied"]), (RC.APPROVED, "jag", 0))
        again = self.c.learn(T0 + 10 ** 9 + 5)                       # re-validation never resets an approval
        self.assertEqual(self.db.recommendation(rid)["status"], RC.APPROVED)
        self.assertEqual(len([r for r in again["recommendations"] if r["scope"] == "ALL"]), 1)


if __name__ == "__main__":
    unittest.main()
