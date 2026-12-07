"""Composite score: component mapping, weights, two-sided (CALL/PUT) classification."""

from __future__ import annotations

import unittest

from app.composite_score import (
    ENTRY_THRESHOLD,
    EXIT_THRESHOLD,
    WEIGHTS,
    classify_composite,
    compute_composite,
    exit_side_for_score,
    imbalance_component,
    net_delta_component,
    option_flow_component,
    smart_money_component,
    spread_health_component,
    sr_proximity_component,
)

ALL_BULL = {k: 1.0 for k in WEIGHTS}
ALL_BEAR = {k: -1.0 for k in WEIGHTS}


class TestWeights(unittest.TestCase):
    def test_weights_match_brief(self):
        self.assertEqual(WEIGHTS, {
            "imbalance": 0.25, "net_delta": 0.20, "smart_money": 0.20,
            "spread_health": 0.15, "sr_proximity": 0.10, "option_flow": 0.10,
        })

    def test_weights_sum_to_one(self):
        self.assertAlmostEqual(sum(WEIGHTS.values()), 1.0)

    def test_thresholds(self):
        self.assertEqual((ENTRY_THRESHOLD, EXIT_THRESHOLD), (0.60, 0.40))


class TestComputeComposite(unittest.TestCase):
    def test_all_bullish_is_plus_one(self):
        self.assertEqual(compute_composite(ALL_BULL), 1.0)

    def test_all_bearish_is_minus_one(self):
        self.assertEqual(compute_composite(ALL_BEAR), -1.0)

    def test_each_weight_alone(self):
        for k, w in WEIGHTS.items():
            with self.subTest(component=k):
                self.assertAlmostEqual(compute_composite({k: 1.0}), w)

    def test_missing_components_count_as_zero(self):
        self.assertEqual(compute_composite({}), 0.0)

    def test_mixed(self):
        # 0.25 + 0.20 - 0.20 + 0.15*0.5 = 0.325
        c = {"imbalance": 1.0, "net_delta": 1.0, "smart_money": -1.0, "spread_health": 0.5}
        self.assertAlmostEqual(compute_composite(c), 0.325)

    def test_clamped(self):
        self.assertEqual(compute_composite({k: 5.0 for k in WEIGHTS}), 1.0)
        self.assertEqual(compute_composite({k: -5.0 for k in WEIGHTS}), -1.0)


class TestClassify(unittest.TestCase):
    def check(self, score, status):
        self.assertEqual(classify_composite(score)[0], status, msg=f"score={score}")

    def test_call_entry(self):
        self.check(0.61, "ENTRY_CALL")
        self.check(1.0, "ENTRY_CALL")

    def test_put_entry(self):
        self.check(-0.61, "ENTRY_PUT")
        self.check(-1.0, "ENTRY_PUT")

    def test_call_exit_band(self):
        self.check(-0.41, "EXIT_CALL")
        self.check(-0.60, "EXIT_CALL")  # exactly -0.60 is not strong enough to enter PE

    def test_put_exit_band(self):
        self.check(0.41, "EXIT_PUT")
        self.check(0.60, "EXIT_PUT")  # exactly +0.60 is not strong enough to enter CE

    def test_neutral(self):
        for s in (0.0, 0.40, -0.40, 0.2, -0.2):
            self.check(s, "NEUTRAL")

    def test_mirror_symmetry(self):
        pairs = {"ENTRY_CALL": "ENTRY_PUT", "EXIT_PUT": "EXIT_CALL", "NEUTRAL": "NEUTRAL"}
        for s in (0.1, 0.39, 0.45, 0.59, 0.61, 0.9):
            up = classify_composite(s)[0]
            down = classify_composite(-s)[0]
            self.assertEqual(pairs[up], down, msg=f"score=±{s}")

    def test_override_beats_everything(self):
        for s in (1.0, -1.0, 0.0):
            status, reason = classify_composite(s, override_exit=True, override_reason="X:EXIT_NOW")
            self.assertEqual((status, reason), ("FORCE_EXIT", "X:EXIT_NOW"))

    def test_override_default_reason(self):
        self.assertEqual(classify_composite(0.9, True)[1], "option_liquidity_exit")


class TestExitSide(unittest.TestCase):
    def test_exit_side(self):
        self.assertEqual(exit_side_for_score(-0.41), "CE")
        self.assertEqual(exit_side_for_score(-0.9), "CE")
        self.assertEqual(exit_side_for_score(0.41), "PE")
        self.assertEqual(exit_side_for_score(0.9), "PE")
        self.assertEqual(exit_side_for_score(0.40), "")
        self.assertEqual(exit_side_for_score(-0.40), "")
        self.assertEqual(exit_side_for_score(0.0), "")


class TestComponents(unittest.TestCase):
    def test_imbalance(self):
        self.assertEqual(imbalance_component(None), 0.0)
        self.assertEqual(imbalance_component(0.52), 0.52)
        self.assertEqual(imbalance_component(3.0), 1.0)
        self.assertEqual(imbalance_component(-3.0), -1.0)

    def test_net_delta(self):
        self.assertEqual(net_delta_component("up"), 1.0)
        self.assertEqual(net_delta_component(" DOWN "), -1.0)
        self.assertEqual(net_delta_component("NEUTRAL"), 0.0)
        self.assertEqual(net_delta_component(None), 0.0)

    def test_smart_money(self):
        self.assertEqual(smart_money_component("SMART_MONEY_BUY"), 1.0)
        self.assertEqual(smart_money_component("watch_accumulation"), 0.5)
        self.assertEqual(smart_money_component("WATCH"), 0.0)
        self.assertEqual(smart_money_component("WATCH_DISTRIBUTION"), -0.5)
        self.assertEqual(smart_money_component("SMART_MONEY_SELL"), -1.0)
        self.assertEqual(smart_money_component("garbage"), 0.0)
        self.assertEqual(smart_money_component(None), 0.0)

    def test_spread_health(self):
        self.assertEqual(spread_health_component("HIGH_LIQUIDITY"), 1.0)
        self.assertEqual(spread_health_component("MODERATE_LIQUIDITY"), 0.0)
        self.assertEqual(spread_health_component("THIN_AVOID"), -1.0)
        self.assertEqual(spread_health_component(None), 0.0)

    def test_sr_proximity(self):
        sup = [{"price": 99.0}]
        res = [{"price": 105.0}]
        # 1 from support, 5 from resistance -> (5-1)/6
        self.assertAlmostEqual(sr_proximity_component(100.0, sup, res), round(4 / 6, 4))
        # closer to resistance -> negative
        self.assertLess(sr_proximity_component(104.0, sup, res), 0)
        # only support / only resistance / nothing / no spot
        self.assertEqual(sr_proximity_component(100.0, sup, []), 1.0)
        self.assertEqual(sr_proximity_component(100.0, [], res), -1.0)
        self.assertEqual(sr_proximity_component(100.0, [], []), 0.0)
        self.assertEqual(sr_proximity_component(None, sup, res), 0.0)
        # spot exactly at both levels -> no tilt
        self.assertEqual(sr_proximity_component(100.0, [{"price": 100.0}], [{"price": 100.0}]), 0.0)

    def test_option_flow(self):
        self.assertEqual(option_flow_component("OK", "UP"), 1.0)
        self.assertEqual(option_flow_component("OK", "DOWN"), -1.0)
        self.assertEqual(option_flow_component("NO_STRIKE", "UP"), 0.0)
        self.assertEqual(option_flow_component(None, "UP"), 0.0)


if __name__ == "__main__":
    unittest.main()
