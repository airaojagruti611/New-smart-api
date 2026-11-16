"""ICARE correlation: daily primary, fresh 1-minute matrix (run_correlation.py) fallback, then sector proxy."""

from __future__ import annotations

import json
import math
import unittest

import run_correlation
import run_icare
from app.candle_types import Candle
from app.correlation import correlation_matrix, correlation_matrix_with_samples
from app.correlation_risk import (
    CorrelationConfig, CorrelationModel, OpenExposure, correlated_exposure, intraday_pairs, log_returns,
)
from tests.test_correlation_risk import BASE, _series
from tests.test_fix_decision_runners import NOW, FakeRedis

CFG = CorrelationConfig()


def mdoc(matrix, samples=None, age_ms=1000, min_overlap=None):
    d = {"ts_ms": NOW - age_ms, "matrix": matrix}
    if samples is not None:
        d["samples"] = samples
    if min_overlap is not None:
        d["min_overlap"] = min_overlap
    return d


PAIR = {"HDFCBANK": {"SBIN": 0.82}, "SBIN": {"HDFCBANK": 0.82}}
PAIR_N = {"HDFCBANK": {"SBIN": 90}, "SBIN": {"HDFCBANK": 90}}


class IntradayPairsTest(unittest.TestCase):
    def test_fresh_with_samples(self):
        self.assertEqual(intraday_pairs(mdoc(PAIR, PAIR_N), NOW, CFG), {("HDFCBANK", "SBIN"): 0.82})

    def test_too_few_samples(self):
        few = {"HDFCBANK": {"SBIN": 12}, "SBIN": {"HDFCBANK": 12}}
        self.assertEqual(intraday_pairs(mdoc(PAIR, few), NOW, CFG), {})

    def test_publisher_min_overlap_guarantee(self):
        self.assertEqual(len(intraday_pairs(mdoc(PAIR, min_overlap=30), NOW, CFG)), 1)
        self.assertEqual(intraday_pairs(mdoc(PAIR, min_overlap=10), NOW, CFG), {})
        self.assertEqual(intraday_pairs(mdoc(PAIR), NOW, CFG), {})          # sample count unknown -> unusable

    def test_stale_missing_disabled(self):
        self.assertEqual(intraday_pairs(mdoc(PAIR, PAIR_N, age_ms=301_000), NOW, CFG), {})
        self.assertEqual(intraday_pairs(None, NOW, CFG), {})
        self.assertEqual(intraday_pairs({"matrix": PAIR, "samples": PAIR_N}, NOW, CFG), {})
        off = CorrelationConfig(intraday_enabled=False)
        self.assertEqual(intraday_pairs(mdoc(PAIR, PAIR_N), NOW, off), {})


class ModelPrecedenceTest(unittest.TestCase):
    def setUp(self):
        a = log_returns(_series(BASE))
        self.daily = {"HDFCBANK": a, "ICICIBANK": a}
        self.sectors = {"HDFCBANK": "BANK", "ICICIBANK": "BANK", "SBIN": "BANK", "AXISBANK": "BANK"}
        intraday = {("HDFCBANK", "ICICIBANK"): 0.1, ("HDFCBANK", "SBIN"): 0.82, ("AXISBANK", "SBIN"): 0.3,
                    ("HDFCBANK", "INFY"): 0.2}
        self.model = CorrelationModel(self.daily, self.sectors, CFG, intraday=intraday)

    def test_daily_is_primary(self):
        self.assertEqual(self.model.rho("HDFCBANK", "ICICIBANK"), (1.0, "returns"))

    def test_intraday_before_sector(self):
        self.assertEqual(self.model.rho("SBIN", "HDFCBANK"), (0.82, "intraday"))

    def test_same_sector_intraday_floored_at_proxy(self):
        self.assertEqual(self.model.rho("SBIN", "AXISBANK"), (0.6, "sector"))
        self.assertEqual(self.model.rho("HDFCBANK", "INFY"), (0.2, "intraday"))     # different sectors: no floor

    def test_sector_proxy_last(self):
        self.assertEqual(self.model.rho("HDFCBANK", "AXISBANK"), (0.6, "sector"))
        self.assertEqual(self.model.rho("HDFCBANK", "TCS"), (None, "unknown"))

    def test_sources_recorded_per_pair(self):
        book = [OpenExposure("ICICIBANK", "CE", 1000), OpenExposure("SBIN", "CE", 1000),
                OpenExposure("AXISBANK", "CE", 1000), OpenExposure("TCS", "CE", 1000)]
        ce = correlated_exposure("HDFCBANK", "CE", book, self.model)
        self.assertEqual(ce.sources, {"ICICIBANK": "returns", "SBIN": "intraday", "AXISBANK": "sector",
                                      "TCS": "unknown"})
        self.assertEqual({c["symbol"]: c["source"] for c in ce.contributors},
                         {"ICICIBANK": "returns", "SBIN": "intraday", "AXISBANK": "sector"})


def _candles(rets, start=100.0, t0=0):
    out, c = [Candle(ts_ms=t0, o=start, h=start, l=start, c=start, v=0)], start
    for i, r in enumerate(rets, 1):
        c *= math.exp(r)
        out.append(Candle(ts_ms=t0 + i * 60_000, o=c, h=c, l=c, c=c, v=0))
    return out


class PublisherTest(unittest.TestCase):
    def test_samples_published(self):
        bars = {"A": _candles(BASE), "B": _candles([2 * x for x in BASE]), "C": _candles(BASE[:10])}
        m, n = correlation_matrix_with_samples(bars, min_overlap=30)
        self.assertAlmostEqual(m["A"]["B"], 1.0)
        self.assertEqual((n["A"]["B"], n["B"]["A"]), (40, 40))
        self.assertNotIn("C", m["A"])
        self.assertEqual(correlation_matrix(bars, min_overlap=30), m)        # old API unchanged
        doc = run_correlation.matrix_doc(NOW, m, n)
        self.assertEqual(set(doc), {"ts_ms", "matrix", "samples", "min_overlap"})
        self.assertEqual(intraday_pairs(doc, NOW, CFG), {("A", "B"): 1.0})


class ICARECacheTest(unittest.TestCase):
    def test_cache_uses_fresh_matrix_and_reports_sources(self):
        r = FakeRedis()          # no md:candles:1d -> no daily history
        r.set(run_icare.CORR_MATRIX_KEY, json.dumps(mdoc(PAIR, PAIR_N)))
        cache = run_icare.CorrelationCache({"HDFCBANK": "BANK", "SBIN": "BANK", "AXISBANK": "BANK"}, CFG)
        model = cache.get(r, ["HDFCBANK", "SBIN", "AXISBANK"], NOW)
        pos = [{"symbol": "SBIN", "side": "CE", "entry_premium": 10, "qty": 100},
               {"symbol": "AXISBANK", "side": "CE", "entry_premium": 10, "qty": 100}]
        exp, detail = run_icare.correlation_for("HDFCBANK", "CE", pos, model)
        self.assertEqual(detail["sources"], {"SBIN": "intraday", "AXISBANK": "sector"})
        self.assertAlmostEqual(exp, 0.82 * 1000 + 0.6 * 1000)
        # Matrix goes stale -> the same pair falls back to the sector proxy.
        r.set(run_icare.CORR_MATRIX_KEY, json.dumps(mdoc(PAIR, PAIR_N, age_ms=10 * 60_000)))
        _, detail = run_icare.correlation_for("HDFCBANK", "CE", pos, cache.get(r, ["HDFCBANK"], NOW))
        self.assertEqual(detail["sources"]["SBIN"], "sector")


if __name__ == "__main__":
    unittest.main()
