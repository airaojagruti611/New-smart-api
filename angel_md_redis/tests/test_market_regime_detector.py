"""Market Regime Detector (breadth: advances vs declines -> CALL/PUT capital bias)."""

from __future__ import annotations

import math
import unittest

from app.market_regime_detector import MarketRegimeDetector


def feed(det: MarketRegimeDetector, up: int = 0, down: int = 0, flat: int = 0) -> None:
    """Feed `up` advancing, `down` declining and `flat` unchanged stocks."""
    n = 0
    for _ in range(up):
        det.ingest_tick({"symbol": f"S{n}", "ltp": "101", "c": "100"})
        n += 1
    for _ in range(down):
        det.ingest_tick({"symbol": f"S{n}", "ltp": "99", "c": "100"})
        n += 1
    for _ in range(flat):
        det.ingest_tick({"symbol": f"S{n}", "ltp": "100", "c": "100"})
        n += 1


def run(up=0, down=0, flat=0, eps=0.0):
    det = MarketRegimeDetector(neutral_eps=eps)
    feed(det, up, down, flat)
    return det.compute()


class TestRegimeClassification(unittest.TestCase):
    def test_no_data(self):
        r = MarketRegimeDetector().compute()
        self.assertEqual(r.regime, "NO_DATA")
        self.assertEqual(r.total, 0)
        self.assertEqual((r.call_alloc_pct, r.put_alloc_pct), (50, 50))

    def test_doc_example_bullish(self):
        # Spec example: A=150, D=50, N=20 -> 68% / BR 3.0 -> Bullish 70/30
        r = run(up=150, down=50, flat=20)
        self.assertEqual((r.advance, r.decline, r.neutral, r.total), (150, 50, 20, 220))
        self.assertAlmostEqual(r.breadth_ratio, 3.0)
        self.assertAlmostEqual(r.advance_pct, 150 / 220 * 100)
        self.assertEqual(r.regime, "BULLISH")
        self.assertEqual((r.call_alloc_pct, r.put_alloc_pct), (70, 30))

    def test_bearish(self):
        r = run(up=50, down=150, flat=20)
        self.assertEqual(r.regime, "BEARISH")
        self.assertEqual((r.call_alloc_pct, r.put_alloc_pct), (30, 70))

    def test_neutral(self):
        r = run(up=100, down=100, flat=20)
        self.assertAlmostEqual(r.breadth_ratio, 1.0)
        self.assertEqual(r.regime, "NEUTRAL")
        self.assertEqual((r.call_alloc_pct, r.put_alloc_pct), (50, 50))

    def test_pcts_sum_to_100(self):
        r = run(up=7, down=5, flat=3)
        self.assertAlmostEqual(r.advance_pct + r.decline_pct + r.neutral_pct, 100.0)


class TestThresholds(unittest.TestCase):
    def test_breadth_ratio_exactly_1_5_is_bullish(self):
        # 30 up / 20 down -> BR 1.5, advance% only 50 -> bullish via ratio rule
        r = run(up=30, down=20, flat=50)
        self.assertAlmostEqual(r.breadth_ratio, 1.5)
        self.assertLess(r.advance_pct, 60.0)
        self.assertEqual(r.regime, "BULLISH")

    def test_breadth_ratio_just_below_1_5_is_neutral(self):
        r = run(up=29, down=20, flat=51)
        self.assertEqual(r.regime, "NEUTRAL")

    def test_breadth_ratio_exactly_0_7_is_bearish(self):
        r = run(up=14, down=20, flat=66)
        self.assertAlmostEqual(r.breadth_ratio, 0.7)
        self.assertEqual(r.regime, "BEARISH")

    def test_breadth_ratio_just_above_0_7_is_neutral(self):
        r = run(up=15, down=20, flat=65)
        self.assertEqual(r.regime, "NEUTRAL")

    def test_bullish_rule_wins_when_both_could_match(self):
        # Bullish is checked first; with BR>=1.5 the regime must be BULLISH.
        r = run(up=3, down=2)
        self.assertEqual(r.regime, "BULLISH")


class TestEdgeCases(unittest.TestCase):
    def test_zero_declines_with_advances_is_inf(self):
        r = run(up=10)
        self.assertTrue(math.isinf(r.breadth_ratio))
        self.assertEqual(r.regime, "BULLISH")

    def test_all_flat(self):
        r = run(flat=10)
        self.assertEqual(r.breadth_ratio, 1.0)
        self.assertEqual(r.regime, "NEUTRAL")

    def test_all_declining(self):
        r = run(down=10)
        self.assertEqual(r.breadth_ratio, 0.0)
        self.assertEqual(r.regime, "BEARISH")

    def test_neutral_eps_band(self):
        det = MarketRegimeDetector(neutral_eps=0.5)
        det.ingest_tick({"symbol": "A", "ltp": "100.3", "c": "100"})  # inside band
        det.ingest_tick({"symbol": "B", "ltp": "99.8", "c": "100"})   # inside band
        det.ingest_tick({"symbol": "C", "ltp": "101", "c": "100"})    # advance
        r = det.compute()
        self.assertEqual((r.advance, r.decline, r.neutral), (1, 0, 2))


class TestNeutralPctBand(unittest.TestCase):
    def test_small_moves_are_flat(self):
        det = MarketRegimeDetector(neutral_pct=0.1)
        det.ingest_tick({"symbol": "A", "ltp": "1000.9", "c": "1000"})  # +0.09%
        det.ingest_tick({"symbol": "B", "ltp": "999.2", "c": "1000"})   # -0.08%
        det.ingest_tick({"symbol": "C", "ltp": "1001.5", "c": "1000"})  # +0.15%
        det.ingest_tick({"symbol": "D", "ltp": "998", "c": "1000"})     # -0.20%
        r = det.compute()
        self.assertEqual((r.advance, r.decline, r.neutral), (1, 1, 2))

    def test_band_scales_with_price(self):
        det = MarketRegimeDetector(neutral_pct=0.1)
        det.ingest_tick({"symbol": "CHEAP", "ltp": "50.10", "c": "50"})  # +0.2% -> advance
        det.ingest_tick({"symbol": "DEAR", "ltp": "3002", "c": "3000"})  # +0.067% -> flat
        r = det.compute()
        self.assertEqual((r.advance, r.neutral), (1, 1))

    def test_wider_of_eps_and_pct_wins(self):
        det = MarketRegimeDetector(neutral_eps=5.0, neutral_pct=0.1)
        det.ingest_tick({"symbol": "A", "ltp": "1004", "c": "1000"})  # inside ₹5
        self.assertEqual(det.compute().neutral, 1)


class TestStale(unittest.TestCase):
    def test_silent_symbol_dropped(self):
        det = MarketRegimeDetector(stale_sec=300)
        det.ingest_tick({"symbol": "OLD", "ltp": "101", "c": "100"}, now=1000.0)
        det.ingest_tick({"symbol": "NEW", "ltp": "99", "c": "100"}, now=1250.0)
        r = det.compute(now=1301.0)  # OLD last seen 301s ago
        self.assertEqual((r.total, r.advance, r.decline), (1, 0, 1))
        self.assertNotIn("OLD", det.latest_by_symbol)

    def test_fresh_tick_keeps_symbol(self):
        det = MarketRegimeDetector(stale_sec=300)
        det.ingest_tick({"symbol": "A", "ltp": "101", "c": "100"}, now=1000.0)
        det.ingest_tick({"symbol": "A", "ltp": "102", "c": "100"}, now=1200.0)
        self.assertEqual(det.compute(now=1400.0).total, 1)

    def test_all_stale_is_no_data(self):
        det = MarketRegimeDetector(stale_sec=60)
        det.ingest_tick({"symbol": "A", "ltp": "101", "c": "100"}, now=0.0)
        self.assertEqual(det.compute(now=100.0).regime, "NO_DATA")

    def test_zero_means_never_drop(self):
        det = MarketRegimeDetector()
        det.ingest_tick({"symbol": "A", "ltp": "101", "c": "100"}, now=0.0)
        self.assertEqual(det.compute(now=10**9).total, 1)


class TestIngest(unittest.TestCase):
    def test_latest_tick_per_symbol_wins(self):
        det = MarketRegimeDetector()
        det.ingest_tick({"symbol": "reliance", "ltp": "101", "c": "100"})
        det.ingest_tick({"symbol": " RELIANCE ", "ltp": "99", "c": "100"})
        r = det.compute()
        self.assertEqual((r.total, r.advance, r.decline), (1, 0, 1))

    def test_bad_ticks_are_ignored(self):
        det = MarketRegimeDetector()
        det.ingest_tick({"ltp": "101", "c": "100"})                     # no symbol
        det.ingest_tick({"symbol": "", "ltp": "101", "c": "100"})       # blank symbol
        det.ingest_tick({"symbol": "A", "ltp": "abc", "c": "100"})      # bad ltp
        det.ingest_tick({"symbol": "B", "ltp": "101"})                  # no prev close
        det.ingest_tick({"symbol": "C", "ltp": None, "c": "100"})       # None ltp
        self.assertEqual(det.compute().regime, "NO_DATA")

    def test_numeric_fields_accepted(self):
        det = MarketRegimeDetector()
        det.ingest_tick({"symbol": "A", "ltp": 101.0, "c": 100})
        self.assertEqual(det.compute().advance, 1)


if __name__ == "__main__":
    unittest.main()
