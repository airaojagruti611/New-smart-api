"""ICARE correlation input: return correlation + side-aware exposure correlation."""

from __future__ import annotations

import math
import unittest

from app.candle_types import Candle
from app.correlation import (
    correlation_matrix,
    exposure_correlation,
    log_returns,
    pearson,
    position_option_side,
)
from run_correlation import payload_for


def series(rets, start=100.0):
    out, px = [Candle(ts_ms=0, o=start, h=start, l=start, c=start, v=1)], start
    for i, r in enumerate(rets, start=1):
        px *= math.exp(r)
        out.append(Candle(ts_ms=i * 60_000, o=px, h=px, l=px, c=px, v=1))
    return out


R = [0.01 * math.sin(i * 0.7) + 0.002 * ((-1) ** i) for i in range(60)]


class CorrelationTest(unittest.TestCase):
    def test_pearson_basics(self):
        self.assertAlmostEqual(pearson([1, 2, 3], [2, 4, 6]), 1.0)
        self.assertAlmostEqual(pearson([1, 2, 3], [3, 2, 1]), -1.0)
        self.assertIsNone(pearson([1, 1, 1], [1, 2, 3]))

    def test_log_returns_keyed_by_later_bar(self):
        lr = log_returns(series([0.01, -0.02]))
        self.assertEqual(sorted(lr), [60_000, 120_000])
        self.assertAlmostEqual(lr[60_000], 0.01)

    def test_matrix_and_min_overlap(self):
        m = correlation_matrix({"A": series(R), "B": series(R), "C": series([-x for x in R]),
                                "D": series(R[:10])}, min_overlap=30)
        self.assertAlmostEqual(m["A"]["B"], 1.0)
        self.assertAlmostEqual(m["A"]["C"], -1.0)
        self.assertNotIn("D", m["A"])

    def test_side_aware_exposure(self):
        m = {"A": {"B": 0.9, "C": -0.8}}
        e = exposure_correlation("A", [("B", "CE")], m)
        self.assertEqual((e.max_corr_ce, e.with_ce), (0.9, "B"))     # same bet
        self.assertEqual(e.max_corr_pe, -0.9)                        # offsetting
        e2 = exposure_correlation("A", [("B", "CE"), ("C", "CE")], m)
        self.assertEqual((e2.max_corr_pe, e2.with_pe), (0.8, "C"))   # PE on A ~ CE on inversely-correlated C
        e3 = exposure_correlation("A", [("A", "PE"), ("Z", "CE")], m)
        self.assertEqual(e3.max_corr_pe, 1.0)
        self.assertEqual(e3.unknown, ["Z"])
        self.assertIsNone(exposure_correlation("A", [], m).max_corr_ce)

    def test_position_side_detection(self):
        self.assertEqual(position_option_side({"side": "PE"}), "PE")
        self.assertEqual(position_option_side({"side": "BUY", "direction": "CALL"}), "CE")
        self.assertEqual(position_option_side({"tradingsymbol": "SBIN26NOV800PE"}), "PE")
        self.assertEqual(position_option_side({}), "")

    def test_payload(self):
        p = payload_for("A", 1, [("B", "CE")], {"A": {"B": 0.5}})
        self.assertEqual(p["max_corr_ce"], "0.5")
        self.assertEqual(p["with_ce"], "B")
        self.assertEqual(p["n_open"], "1")


if __name__ == "__main__":
    unittest.main()
