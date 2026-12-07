"""Spec "Module 18: Slippage Estimator": worked examples, dynamic limit, slicing, fill join, recalibration."""

from __future__ import annotations

import json
import unittest

import run_slippage_estimator as rse
from app.order_executor.market import Quote
from app.slippage_calibration import (
    CalibrationConfig, actual_slippage, bucket_key, join_fill, recalibrate, update_stats,
)
from app.slippage_estimator import (
    INVALID_BID_ASK, STALE_QUOTE, SlippagePolicy, check_quote, dynamic_slippage_limit, estimate_slippage,
    evaluate_execution, net_expected_pnl, slice_recommendation, units_within,
)
from tests.test_slippage_estimator import APPROVAL, BIDASK_DOC, FakeRedis

NOW = 10_000
# Spec §2/§4 book: bid 100.60 x 150, ask ladder 101.00/100, 101.10/100, 101.30/150, 101.60/200
BOOK = Quote(ts_ms=NOW, bid=100.60, ask=101.00, bid_qty=150, ask_qty=100,
             bid_levels=((100.60, 150), (100.50, 150)),
             ask_levels=((101.00, 100), (101.10, 100), (101.30, 150), (101.60, 200)))


class SpecExamplesTest(unittest.TestCase):
    def test_spread(self):
        e = estimate_slippage(BOOK, 1, 25, "BUY")
        self.assertAlmostEqual(e["spread"], 0.40)
        self.assertAlmostEqual(e["mid"], 100.80)
        self.assertAlmostEqual(e["spread_pct"], 0.3968, places=4)        # ~0.397 %

    def test_depth_vwap_250_units(self):
        e = estimate_slippage(BOOK, 10, 25, "BUY")                       # 250 units
        self.assertAlmostEqual(e["vwap"], 101.10, places=4)
        self.assertAlmostEqual(e["slippage_per_unit"], 0.10, places=4)

    def test_actual_slippage_formulas(self):
        self.assertEqual(actual_slippage("BUY", 101.20, 101.00)["per_unit"], 0.20)
        self.assertEqual(actual_slippage("SELL", 100.40, 100.60)["per_unit"], 0.20)
        self.assertLess(actual_slippage("BUY", 100.95, 101.00)["per_unit"], 0)       # price improvement
        self.assertAlmostEqual(actual_slippage("BUY", 101.20, 101.00)["pct"], 0.198, places=3)
        self.assertIsNone(actual_slippage("BUY", None, 101.0))

    def test_net_expected_pnl(self):
        self.assertEqual(net_expected_pnl(1000.0, 50.0, 60.0, 90.0), 800.0)
        self.assertIsNone(net_expected_pnl(None, 1, 1, 1))


class QuoteCheckTest(unittest.TestCase):
    def test_rejects(self):
        self.assertIsNone(check_quote(BOOK, NOW + 1000, 3000))
        self.assertEqual(check_quote(BOOK, NOW + 5000, 3000), STALE_QUOTE)
        self.assertEqual(check_quote(Quote(ts_ms=NOW, bid=101.0, ask=100.0), NOW, 3000), INVALID_BID_ASK)
        self.assertEqual(check_quote(Quote(ts_ms=NOW, bid=0.0, ask=100.0), NOW, 3000), INVALID_BID_ASK)
        self.assertEqual(check_quote(Quote(ts_ms=NOW, bid=100.0, ask=100.0), NOW, 3000), INVALID_BID_ASK)
        stale = evaluate_execution(BOOK, 1, 25, NOW + 60_000)
        self.assertEqual((stale["decision"], stale["recommended_lots"]), ("WAIT_FOR_FRESH_QUOTE", 0))
        urgent = evaluate_execution(BOOK, 1, 25, NOW + 60_000, side="SELL", urgent_exit=True)
        self.assertEqual(urgent["decision"], "EMERGENCY_EXIT_POLICY")


class DynamicLimitTest(unittest.TestCase):
    def test_min_of_three(self):
        lim = dynamic_slippage_limit(101.0, 0.40, SlippagePolicy(policy_pct=0.5), edge_per_unit=4.0)
        # policy 0.505, economics 25 % x 4 = 1.0, liquidity 1 x spread = 0.40
        self.assertEqual((lim["s_policy"], lim["s_economics"], lim["s_liquidity"]), (0.505, 1.0, 0.40))
        self.assertEqual((lim["s_max"], lim["binding"]), (0.40, "s_liquidity"))
        thin_edge = dynamic_slippage_limit(101.0, 0.40, SlippagePolicy(), edge_per_unit=0.4)
        self.assertEqual(thin_edge["binding"], "s_economics")
        self.assertEqual(dynamic_slippage_limit(101.0, None, SlippagePolicy())["binding"], "s_policy")
        self.assertEqual(dynamic_slippage_limit(10.0, 0.05, SlippagePolicy(policy_abs=0.02))["s_max"], 0.02)

    def test_premium_scale(self):
        """A Rs 0.20 move matters on a Rs 10 option, much less on Rs 300 (percentage policy)."""
        self.assertEqual(dynamic_slippage_limit(10.0, None)["s_max"], 0.05)
        self.assertEqual(dynamic_slippage_limit(300.0, None)["s_max"], 1.5)


class SliceTest(unittest.TestCase):
    def test_units_within_limit(self):
        self.assertEqual(units_within(BOOK.ask_levels, 101.10, "BUY"), 200)
        self.assertEqual(units_within(BOOK.bid_levels, 100.55, "SELL"), 150)

    def test_slice_recommendation(self):
        self.assertEqual(slice_recommendation(10, 25, 200), {"slice_lots": 8, "slices": 2})
        self.assertEqual(slice_recommendation(10, 25, 200, freeze_qty=101), {"slice_lots": 4, "slices": 3})
        self.assertEqual(slice_recommendation(10, 25, 10), {"slice_lots": 0, "slices": 0})


class DecisionTest(unittest.TestCase):
    def test_normal_small_order(self):
        ex = evaluate_execution(BOOK, 1, 25, NOW, gross_ev_per_lot=200.0, charges_total=50.0)
        self.assertEqual(ex["decision"], "NORMAL")
        self.assertEqual(ex["expected_slippage_per_unit"], 0.0)
        self.assertGreater(ex["net_expected_pnl"], 0)

    def test_large_order_reduced(self):
        # 400 units walk to a 101.2125 VWAP (slippage 0.2125). A thin edge (0.4/unit -> S_max 25 % = 0.10)
        # leaves only the 200 units at <= 101.10 inside the limit -> a smaller order.
        ex = evaluate_execution(BOOK, 16, 25, NOW, gross_ev_per_lot=0.4 * 25, charges_total=0.0)
        self.assertAlmostEqual(ex["expected_slippage_per_unit"], 0.2125)
        self.assertEqual(ex["limits"]["binding"], "s_economics")
        self.assertEqual(ex["decision"], "REDUCE_QUANTITY")
        self.assertEqual(ex["recommended_lots"], 8)             # 200 units at <= 101.10

    def test_costs_destroy_edge(self):
        ex = evaluate_execution(BOOK, 1, 25, NOW, gross_ev_per_lot=5.0, charges_total=50.0)
        self.assertEqual(ex["decision"], "REJECT")
        self.assertIn("COSTS_EXCEED_EDGE", ex["reasons"])

    def test_calibration_bias_applied(self):
        ex = evaluate_execution(BOOK, 1, 25, NOW, calibration_bias_pct=0.5)
        self.assertAlmostEqual(ex["expected_slippage_per_unit"], 0.505)
        self.assertEqual(ex["decision"], "REDUCE_QUANTITY" if ex["slice_lots"] else "REJECT")

    def test_controlled_limit_on_moderate_spread(self):
        wide = Quote(ts_ms=NOW, bid=99.0, ask=100.0, ask_levels=((100.0, 500),), bid_levels=((99.0, 500),))
        ex = evaluate_execution(wide, 1, 25, NOW)
        self.assertEqual(ex["decision"], "CONTROLLED_LIMIT")     # 1 % spread


class CalibrationTest(unittest.TestCase):
    def test_bucket(self):
        self.assertEqual(bucket_key("buy", 0.3, 101.0, 25, 550), "BUY|LIQ|P100-300|SMALL")
        self.assertEqual(bucket_key("SELL", 2.0, 15.0, 500, 550), "SELL|ILLIQ|P0-20|LARGE")

    def test_join(self):
        est = {"entry": estimate_slippage(BOOK, 10, 25, "BUY"), "bucket": "B1", "calibration_bias_pct": 0.0}
        rep = {"trade_id": "T1", "option_symbol": "X", "average_fill_price": 101.30, "filled_qty": 250,
               "reference_price": 101.05, "remaining_lots": 0, "charges": {"total": 60.0}}
        rec = join_fill(est, rep)
        self.assertEqual(rec["bucket"], "B1")
        self.assertAlmostEqual(rec["estimated_slippage_per_unit"], 0.10)
        self.assertAlmostEqual(rec["actual_slippage_per_unit"], 0.30)
        self.assertAlmostEqual(rec["error_per_unit"], 0.20)
        self.assertAlmostEqual(rec["actual_slippage_vs_submit"], 0.25)
        self.assertEqual(rec["charges"], 60.0)
        self.assertIsNone(join_fill(est, dict(rep, filled_qty=0)))

    def test_recalibration_needs_samples_and_holdout(self):
        cfg = CalibrationConfig(min_samples=10)
        few = recalibrate([0.25] * 5, cfg)
        self.assertEqual(few["status"], "INSUFFICIENT_DATA")
        self.assertEqual(few["flag"], "UNDERESTIMATING")            # consistent 0.25 % underestimate
        res = recalibrate([0.25 + 0.01 * (i % 3) for i in range(30)], cfg)
        self.assertEqual(res["status"], "ACCEPTED")
        self.assertAlmostEqual(res["bias_pct"], 0.26, places=2)
        self.assertLess(res["mae_holdout_after"], res["mae_holdout_before"])
        capped = recalibrate([9.0] * 30, cfg)
        self.assertEqual(capped["bias_pct"], cfg.max_bias_pct)       # sensible bounds
        # noise that does not generalise to the holdout is rejected
        noisy = recalibrate([1.0] * 21 + [-1.0] * 9, cfg)
        self.assertEqual(noisy["status"], "REJECTED_OUT_OF_SAMPLE")
        self.assertEqual(noisy["bias_pct"], 0.0)

    def test_update_stats_bounded(self):
        s = None
        for i in range(5):
            s = update_stats(s, float(i), CalibrationConfig(keep_last=3))
        self.assertEqual((s["n"], s["errors"]), (5, [2.0, 3.0, 4.0]))


class RunnerJoinTest(unittest.TestCase):
    def test_estimate_then_fill_join_and_calibration(self):
        r = FakeRedis()
        r.kv["md:bidask:latest:TCS26OCT2100CE"] = json.dumps(BIDASK_DOC)
        est = rse.handle_message(r, dict(APPROVAL, gross_ev="2000", charges="80"), 1000, msg_id="5-0")
        self.assertIn(est["decision"], ("NORMAL", "CONTROLLED_LIMIT", "REDUCE_QUANTITY", "REDUCE_OR_WAIT"))
        self.assertIn("md:slippage:by_source:5-0", r.kv)
        report = {"event": "REPORT", "trade_id": "T1", "source_id": "5-0", "option_symbol": "TCS26OCT2100CE",
                  "average_fill_price": "100.9", "filled_qty": "150", "reference_price": "100",
                  "received_ms": "1000", "remaining_lots": "0", "mode": "live", "charges": json.dumps({"total": 55.0})}
        rec = rse.handle_fill(r, report, 2000)
        self.assertAlmostEqual(rec["actual_slippage_per_unit"], 0.9)
        self.assertAlmostEqual(rec["error_per_unit"], 0.9 - est["entry"]["slippage_per_unit"], places=4)
        self.assertEqual(r.streams[-1][0], "md:slippage:fill_error")
        cal = json.loads(r.kv[f"md:slippage:calib:{est['bucket']}"])
        self.assertEqual((cal["status"], cal["n"]), ("INSUFFICIENT_DATA", 1))
        self.assertIsNone(rse.handle_fill(r, dict(report, event="FILL"), 2000))
        self.assertIsNone(rse.handle_fill(r, dict(report, source_id="nope", received_ms="999999"), 2000))

    def test_stale_quote_status(self):
        r = FakeRedis()
        r.kv["md:bidask:latest:TCS26OCT2100CE"] = json.dumps(BIDASK_DOC)
        est = rse.handle_message(r, APPROVAL, 60_000)
        self.assertEqual((est["status"], est["decision"]), ("STALE_QUOTE", "WAIT_FOR_FRESH_QUOTE"))

    def test_accepted_bias_used(self):
        r = FakeRedis()
        r.kv["md:bidask:latest:TCS26OCT2100CE"] = json.dumps(BIDASK_DOC)
        plain = rse.handle_message(r, APPROVAL, 1000)
        r.kv[f"md:slippage:calib:{plain['bucket']}"] = json.dumps({"status": "ACCEPTED", "bias_pct": 0.3})
        biased = rse.handle_message(r, APPROVAL, 1000)
        self.assertEqual(biased["calibration_bias_pct"], 0.3)
        self.assertAlmostEqual(biased["execution"]["expected_slippage_per_unit"],
                               plain["execution"]["expected_slippage_per_unit"] + 0.3, places=4)


if __name__ == "__main__":
    unittest.main()
