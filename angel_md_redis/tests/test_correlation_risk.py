"""Spec §18.8 correlation engine: return correlation, sector fallback, aligned exposure cap."""

from __future__ import annotations

import math
import unittest

from app.correlation_risk import (
    CorrelationConfig, CorrelationModel, OpenExposure, correlated_exposure, correlation_room, direction,
    log_returns, pearson, return_correlation,
)


def _series(rets, start=100.0):
    closes, c = [(0, start)], start
    for i, r in enumerate(rets, 1):
        c *= math.exp(r)
        closes.append((i, c))
    return closes


BASE = [0.01 * ((i * 7) % 5 - 2) for i in range(40)]


class ReturnsTest(unittest.TestCase):
    def test_log_returns(self):
        r = log_returns([(1, 100.0), (2, 110.0), (3, 0.0), (4, 50.0), (5, 55.0)])
        self.assertAlmostEqual(r[2], math.log(1.1))
        self.assertNotIn(3, r)
        self.assertNotIn(4, r)              # previous close invalid -> no return
        self.assertAlmostEqual(r[5], math.log(1.1))

    def test_pearson(self):
        self.assertAlmostEqual(pearson([1, 2, 3], [2, 4, 6]), 1.0)
        self.assertAlmostEqual(pearson([1, 2, 3], [3, 2, 1]), -1.0)
        self.assertIsNone(pearson([1, 1, 1], [1, 2, 3]))

    def test_min_overlap(self):
        a = log_returns(_series(BASE))
        b = log_returns(_series([2 * x for x in BASE]))
        self.assertAlmostEqual(return_correlation(a, b, 60, 20), 1.0)
        self.assertIsNone(return_correlation(a, b, 60, 50))


class ModelTest(unittest.TestCase):
    def setUp(self):
        a = log_returns(_series(BASE))
        inv = log_returns(_series([-x for x in BASE]))
        self.model = CorrelationModel({"HDFCBANK": a, "ICICIBANK": a, "GOLDX": inv},
                                      {"HDFCBANK": "BANK", "ICICIBANK": "BANK", "SBIN": "BANK", "TCS": "IT"})

    def test_sources(self):
        self.assertEqual(self.model.rho("HDFCBANK", "ICICIBANK"), (1.0, "returns"))
        self.assertEqual(self.model.rho("SBIN", "HDFCBANK"), (0.6, "sector"))     # no history for SBIN
        self.assertEqual(self.model.rho("TCS", "HDFCBANK"), (None, "unknown"))
        self.assertEqual(self.model.rho("tcs", "TCS"), (1.0, "self"))

    def test_aligned_exposure(self):
        book = [OpenExposure("ICICIBANK", "CE", 20_000), OpenExposure("SBIN", "PE", 10_000),
                OpenExposure("TCS", "CE", 50_000), OpenExposure("GOLDX", "PE", 8_000)]
        ce = correlated_exposure("HDFCBANK", "CE", book, self.model)
        # ICICI CE (rho 1) counts fully; SBIN PE is the opposite bet (not netted, not counted);
        # GOLDX PE on an inversely-correlated stock is the SAME bet (rho -1 x -1); TCS unknown.
        self.assertEqual(ce.exposure, 28_000.0)
        self.assertEqual({c["symbol"] for c in ce.contributors}, {"ICICIBANK", "GOLDX"})
        self.assertEqual(ce.unknown, ["TCS"])
        pe = correlated_exposure("HDFCBANK", "PE", book, self.model)
        self.assertEqual(pe.exposure, 6_000.0)          # SBIN PE via the sector proxy 0.6 x 10,000

    def test_room_and_direction(self):
        self.assertEqual(correlation_room(100_000, 25_000, CorrelationConfig(max_correlated_pct=40)), 15_000.0)
        self.assertEqual(correlation_room(100_000, 90_000), 0.0)
        self.assertEqual((direction("CE"), direction("BUY PUT"), direction("")), (1, -1, 0))


if __name__ == "__main__":
    unittest.main()
