"""Slippage Estimator — EXIT (SELL) side: estimate at the exit request, join to the executor's exit fill."""

from __future__ import annotations

import json
import unittest

import run_slippage_estimator as rse
from app.order_executor import exit_engine as X
from app.order_executor.charges import ChargeRates
from app.order_executor.market import Quote, quote_from_bidask
from app.slippage_exit import (
    NORMAL, URGENT, ExitSlippageConfig, build_exit_estimate, exit_bucket, join_exit_fill, urgency_class,
)
from tests.test_slippage_estimator import BIDASK_DOC, FakeRedis

TSYM = "TCS26OCT2100CE"
REQ = {"trade_id": "P1", "tradingsymbol": TSYM, "symbol": "TCS", "qty": "150", "orig_qty": "150",
       "lot_size": "75", "reason": "SL", "limit_floor": "", "bid": "99", "exec_mode": "paper", "ts_ms": "900"}
# bid ladder 99 x 100, 98 x 100: 150 units -> VWAP (99*100 + 98*50) / 150, 1/3 below the bid
EST_UNIT = 99.0 - (99 * 100 + 98 * 50) / 150


def report(avg="98.5", filled="150", **kw):
    """md:exec:exit_fill / EXIT_REPORT as the executor flattens it (all strings)."""
    rep = {"exit_id": "EXT_20261117_001", "trade_id": "P1", "tradingsymbol": TSYM, "symbol": "TCS",
           "reason": "SL", "status": "EXIT_FILLED", "requested_qty": "150.0", "filled_qty": filled,
           "remaining_qty": "0.0", "avg_price": avg, "reference_bid": "99.0", "slippage": "0.5",
           "charges": "12.5", "signal_ts_ms": "900", "received_ms": "1000", "exec_mode": "live"}   # live: only real fills calibrate (2026-12-07)
    rep.update(kw)
    return rep


class UrgencyTest(unittest.TestCase):
    def test_classes(self):
        self.assertEqual(urgency_class(REQ), NORMAL)
        self.assertEqual(urgency_class(dict(REQ, execution_policy="EMERGENCY")), URGENT)
        self.assertEqual(urgency_class(dict(REQ, reason="CIRCUIT_BREAKER")), URGENT)
        self.assertEqual(urgency_class(dict(REQ, primary_reason="DATA_STALE")), URGENT)
        self.assertEqual(urgency_class(dict(REQ, reason="FORCED_STALE_FILL")), URGENT)
        self.assertEqual(urgency_class(dict(REQ, urgency="HIGH", execution_policy="NORMAL")), NORMAL)
        cfg = ExitSlippageConfig(urgent_levels=frozenset({"HIGH"}))
        self.assertEqual(urgency_class(dict(REQ, urgency="HIGH"), cfg), URGENT)

    def test_bucket_suffix(self):
        self.assertEqual(exit_bucket("SELL|LIQ|P20-100|SMALL", NORMAL), "SELL|LIQ|P20-100|SMALL")
        self.assertEqual(exit_bucket("SELL|LIQ|P20-100|SMALL", URGENT), "SELL|LIQ|P20-100|SMALL|URGENT")


class ExitEstimateTest(unittest.TestCase):
    def setUp(self):
        self.q = quote_from_bidask(BIDASK_DOC)

    def test_sell_walks_bid_ladder_reference_bid(self):
        e = build_exit_estimate(REQ, self.q, 1000)
        self.assertTrue(e["estimate_available"])
        self.assertEqual((e["side"], e["kind"], e["status"], e["reference_bid"]), ("SELL", "EXIT", "OK", 99.0))
        self.assertAlmostEqual(e["exit"]["vwap"], (99 * 100 + 98 * 50) / 150, places=4)
        self.assertAlmostEqual(e["expected_slippage_per_unit"], EST_UNIT, places=4)   # positive = below the bid
        self.assertAlmostEqual(e["expected_fill_price"], 99.0 - EST_UNIT, places=3)
        self.assertEqual(e["bucket"], "SELL|ILLIQ|P20-100|LARGE")
        self.assertEqual(e["decision"], "EXIT")
        self.assertEqual(e["request_ts_ms"], 900)

    def test_urgent_bucket_and_decision(self):
        e = build_exit_estimate(dict(REQ, execution_policy="EMERGENCY"), self.q, 1000)
        self.assertEqual(e["bucket"], "SELL|ILLIQ|P20-100|LARGE|URGENT")
        self.assertEqual((e["urgency_class"], e["decision"]), (URGENT, "EMERGENCY_EXIT_POLICY"))

    def test_accepted_bias_only(self):
        b = "SELL|ILLIQ|P20-100|LARGE"
        e = build_exit_estimate(REQ, self.q, 1000, calib={b: {"status": "ACCEPTED", "bias_pct": 1.0}})
        self.assertAlmostEqual(e["expected_slippage_per_unit"], EST_UNIT + 0.99, places=4)
        e2 = build_exit_estimate(REQ, self.q, 1000, calib={b: {"status": "INSUFFICIENT_DATA", "bias_pct": 1.0}})
        self.assertEqual(e2["calibration_bias_pct"], 0.0)

    def test_stale_missing_invalid_quote_no_estimate(self):
        for q, now, why in ((self.q, 60_000, "STALE_QUOTE"), (None, 1000, "NO_QUOTE"),
                            (Quote(ts_ms=1, bid=99.0, ask=99.0), 1000, "INVALID_BID_ASK")):
            e = build_exit_estimate(REQ, q, now)
            self.assertFalse(e["estimate_available"])
            self.assertEqual(e["status"], why)
            self.assertIsNone(e["bucket"])
            self.assertIsNone(e["expected_slippage_per_unit"])

    def test_no_bid_depth(self):
        e = build_exit_estimate(REQ, Quote(ts_ms=1, bid=99.0, ask=100.0), 1000)
        self.assertEqual((e["status"], e["estimate_available"]), ("NO_DEPTH", False))


class ExitJoinTest(unittest.TestCase):
    def setUp(self):
        self.est = build_exit_estimate(REQ, quote_from_bidask(BIDASK_DOC), 1000)

    def test_sign_convention_worse_is_positive(self):
        rec = join_exit_fill(self.est, report(avg="98.5"))
        self.assertEqual((rec["side"], rec["kind"]), ("SELL", "EXIT"))
        self.assertAlmostEqual(rec["actual_slippage_per_unit"], 0.5)          # sold 0.5 below the bid
        self.assertAlmostEqual(rec["error_per_unit"], 0.5 - EST_UNIT, places=4)
        self.assertGreater(rec["error_pct"], 0)                                # worse than estimated
        self.assertFalse(rec["improvement"])
        self.assertEqual(rec["bucket"], self.est["bucket"])
        self.assertEqual(rec["exit_id"], "EXT_20261117_001")

    def test_better_than_estimate_negative(self):
        rec = join_exit_fill(self.est, report(avg="99.2"))
        self.assertAlmostEqual(rec["actual_slippage_per_unit"], -0.2)
        self.assertLess(rec["error_pct"], 0)
        self.assertTrue(rec["improvement"])

    def test_sign_matches_buy_convention(self):
        # BUY: filled above the ask = positive; SELL: filled below the bid = positive
        from app.slippage_calibration import actual_slippage
        self.assertGreater(actual_slippage("BUY", 100.5, 100.0)["pct"], 0)
        self.assertGreater(join_exit_fill(self.est, report(avg="98.0"))["actual_slippage_per_unit"], 0)

    def test_unavailable_or_unfilled_not_joined(self):
        stale = build_exit_estimate(REQ, quote_from_bidask(BIDASK_DOC), 60_000)
        self.assertIsNone(join_exit_fill(stale, report()))
        self.assertIsNone(join_exit_fill(self.est, report(filled="0")))
        self.assertIsNone(join_exit_fill(self.est, report(avg="")))


class ExitRunnerTest(unittest.TestCase):
    def setUp(self):
        self.r = FakeRedis()
        self.r.kv[f"md:bidask:latest:{TSYM}"] = json.dumps(BIDASK_DOC)

    def test_request_publishes_and_stores(self):
        est = rse.handle_exit_request(self.r, REQ, 1000, msg_id="900-0")
        name, row = self.r.streams[-1]
        self.assertEqual(name, "md:slippage:estimate")
        self.assertEqual((row["side"], row["kind"], row["trade_id"], row["status"]), ("SELL", "EXIT", "P1", "OK"))
        self.assertIn("md:slippage:exit:P1:900", self.r.kv)
        self.assertIn("md:slippage:exit:latest:P1", self.r.kv)
        self.assertNotIn(f"md:slippage:latest:{TSYM}", self.r.kv)     # the entry join key stays untouched
        self.assertEqual(est["source_id"], "900-0")

    def test_request_without_ts_uses_stream_id(self):
        req = {k: v for k, v in REQ.items() if k != "ts_ms"}
        est = rse.handle_exit_request(self.r, req, 5000, msg_id="4200-0")
        self.assertEqual(est["request_ts_ms"], 4200)

    def test_skips_empty_requests(self):
        self.assertIsNone(rse.handle_exit_request(self.r, dict(REQ, qty="0"), 1000))
        self.assertIsNone(rse.handle_exit_request(self.r, dict(REQ, trade_id=""), 1000))
        self.assertEqual(self.r.streams, [])

    def test_fill_join_feeds_sell_bucket_once(self):
        est = rse.handle_exit_request(self.r, REQ, 1000, msg_id="900-0")
        rec = rse.handle_exit_fill(self.r, dict(report(), event="EXIT_REPORT"), 2000)
        self.assertAlmostEqual(rec["error_per_unit"], 0.5 - EST_UNIT, places=4)
        name, row = self.r.streams[-1]
        self.assertEqual((name, row["side"], row["kind"]), ("md:slippage:fill_error", "SELL", "EXIT"))
        stats = json.loads(self.r.kv[f"md:slippage:calib:stats:{est['bucket']}"])
        self.assertEqual(stats["n"], 1)
        cal = json.loads(self.r.kv[f"md:slippage:calib:{est['bucket']}"])
        self.assertEqual((cal["status"], cal["n"]), ("INSUFFICIENT_DATA", 1))
        # the same report again on md:exec:exit_fill -> not double-counted
        self.assertIsNone(rse.handle_exit_fill(self.r, report(), 2100))
        self.assertEqual(json.loads(self.r.kv[f"md:slippage:calib:stats:{est['bucket']}"])["n"], 1)

    def test_entry_report_ignored_by_exit_handler(self):
        rse.handle_exit_request(self.r, REQ, 1000)
        self.assertIsNone(rse.handle_exit_fill(self.r, dict(report(), event="REPORT"), 2000))

    def test_fallback_join_by_latest_within_window(self):
        rse.handle_exit_request(self.r, REQ, 1000)
        rec = rse.handle_exit_fill(self.r, report(signal_ts_ms="", exit_id="X2"), 2000)
        self.assertIsNotNone(rec)
        self.assertIsNone(rse.handle_exit_fill(self.r, report(signal_ts_ms="", exit_id="X3",
                                                                 received_ms="999999"), 2000))

    def test_stale_quote_recorded_but_not_joined(self):
        est = rse.handle_exit_request(self.r, REQ, 60_000)
        self.assertEqual((est["status"], est["estimate_available"]), ("STALE_QUOTE", False))
        self.assertEqual(self.r.streams[-1][1]["status"], "STALE_QUOTE")
        n = len(self.r.streams)
        self.assertIsNone(rse.handle_exit_fill(self.r, report(), 61_000))
        self.assertEqual(len(self.r.streams), n)
        self.assertFalse(any(k.startswith("md:slippage:calib:") for k in self.r.kv))

    def test_urgent_exits_calibrate_separately(self):
        rse.handle_exit_request(self.r, REQ, 1000)
        rse.handle_exit_fill(self.r, report(), 2000)
        urgent = dict(REQ, trade_id="P2", ts_ms="950", execution_policy="EMERGENCY", urgency="HIGH")
        rse.handle_exit_request(self.r, urgent, 1000)
        rec = rse.handle_exit_fill(self.r, report(trade_id="P2", exit_id="EXT_2", signal_ts_ms="950", avg="97"), 2000)
        self.assertEqual(rec["bucket"], "SELL|ILLIQ|P20-100|LARGE|URGENT")
        self.assertEqual(rec["urgency_class"], URGENT)
        normal = json.loads(self.r.kv["md:slippage:calib:stats:SELL|ILLIQ|P20-100|LARGE"])
        urg = json.loads(self.r.kv["md:slippage:calib:stats:SELL|ILLIQ|P20-100|LARGE|URGENT"])
        self.assertEqual((normal["n"], urg["n"]), (1, 1))
        self.assertNotEqual(normal["errors"], urg["errors"])

    def test_real_executor_exit_report_joins(self):
        """Field mapping against app.order_executor.exit_engine.exit_report (paper fill path)."""
        rse.handle_exit_request(self.r, REQ, 1000, msg_id="900-0")
        st = X.new_exit_state("EXT_20261117_009", dict(REQ), 1000)
        st.first_reference, st.status, st.finished_ms = 99.0, X.EXIT_FILLED, 1500
        st.fills = [[98.9, 100.0, 1400], [98.6, 50.0, 1450]]
        rep = X.exit_report(st, ChargeRates(), "paper")
        flat = {k: "" if v is None else (json.dumps(v) if isinstance(v, (list, dict)) else str(v))
                for k, v in rep.items()}
        rec = rse.handle_exit_fill(self.r, dict(flat, event="EXIT_REPORT"), 2000)
        self.assertIsNotNone(rec)
        avg = (98.9 * 100 + 98.6 * 50) / 150
        self.assertAlmostEqual(rec["fill_price"], round(avg, 4), places=4)
        self.assertAlmostEqual(rec["actual_slippage_per_unit"], round(99.0 - round(avg, 4), 4), places=4)
        self.assertEqual((rec["trade_id"], rec["exit_id"]), ("P1", "EXT_20261117_009"))

    def test_entry_join_unaffected(self):
        """An exit estimate never answers an entry REPORT (separate keys)."""
        rse.handle_exit_request(self.r, REQ, 1000)
        entry_report = {"event": "REPORT", "trade_id": "T1", "source_id": "x", "option_symbol": TSYM,
                        "average_fill_price": "100.5", "filled_qty": "150", "received_ms": "1000"}
        self.assertIsNone(rse.handle_fill(self.r, entry_report, 2000))


if __name__ == "__main__":
    unittest.main()
