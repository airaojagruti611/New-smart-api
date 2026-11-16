"""Runner glue: greeks regime / vacuum payloads, Expected Move GPS + vacuum inputs."""

from __future__ import annotations

import json
import unittest

import run_expected_move as rem
import run_greeks_regime as rgr
import run_vacuum_zone as rvz
from app.greeks_regime import RegimeSnapshot, SideGreeks, classify, compute_features
from app.vacuum_zone import detect

NOW = 1_700_000_000_000


class FakeRedis:
    def __init__(self, kv):
        self.kv = kv

    def get(self, k):
        return self.kv.get(k)

    def scan_iter(self, match="*", count=None):
        pre = match.rstrip("*")
        return [k for k in self.kv if k.startswith(pre)]


class RegimeRunnerTest(unittest.TestCase):
    def test_snapshot_joins_oi_and_spot(self):
        kv = {
            f"{rgr.GREEKS_PHASE_UNDERLYING_PREFIX}ABC:CE": json.dumps(
                {"ts_ms": NOW, "tradingsymbol": "ABC25CE", "delta": "0.5", "gamma": "0.01", "iv": "20"}),
            f"{rgr.OI_LATEST_PREFIX}ABC25CE": json.dumps({"ts_ms": NOW, "open_interest": "1200"}),
            f"{rgr.OI_UNDERLYING_LATEST_PREFIX}ABC": json.dumps({"ts_ms": NOW, "spot": "1001.5"}),
        }
        s = rgr.build_snapshot(FakeRedis(kv), "ABC", NOW)
        self.assertEqual(s.spot, 1001.5)
        self.assertEqual(s.ce.oi, 1200.0)
        self.assertIsNone(s.pe.delta)

    def test_stale_phase_docs_skipped(self):
        kv = {f"{rgr.GREEKS_PHASE_UNDERLYING_PREFIX}ABC:CE": json.dumps({"ts_ms": NOW - 10 * 60_000, "delta": "0.5"})}
        self.assertIsNone(rgr.build_snapshot(FakeRedis(kv), "ABC", NOW))

    def test_payload_fields(self):
        f = compute_features(RegimeSnapshot(0, 1000.0, SideGreeks("C", 0.5, 0.01, -1, 4, 20, 100)),
                             RegimeSnapshot(1, 1000.0, SideGreeks("C", 0.5, 0.01, -1, 4, 20, 100)))
        p = rgr.to_payload("ABC", NOW, classify(f))
        for k in ("regime", "score_markdown", "prob_markup", "gps_bullish", "exit_readiness", "breakout_readiness"):
            self.assertIn(k, p)


class ExpectedMoveGlueTest(unittest.TestCase):
    def test_gps_picks_direction(self):
        doc = {"gps_bullish": "70", "gps_bearish": "30"}
        self.assertEqual(rem.participation_for_direction(doc, "STRONG_BULLISH"), 70.0)
        self.assertEqual(rem.participation_for_direction(doc, "BEARISH"), 30.0)
        self.assertIsNone(rem.participation_for_direction(doc, "NEUTRAL"))
        self.assertIsNone(rem.participation_for_direction(None, "BULLISH"))

    def test_fresh_doc(self):
        self.assertIsNone(rem._fresh_doc({"ts_ms": NOW - 400_000}, NOW, 300_000))
        self.assertEqual(rem._fresh_doc({"ts_ms": NOW}, NOW, 300_000), {"ts_ms": NOW})


class VacuumRunnerTest(unittest.TestCase):
    def test_strike_oi_map_sums_call_and_put(self):
        kv = {
            f"{rvz.OI_LATEST_PREFIX}A100CE": json.dumps({"ts_ms": NOW, "underlying": "A", "strike": "100", "open_interest": "10"}),
            f"{rvz.OI_LATEST_PREFIX}A100PE": json.dumps({"ts_ms": NOW, "underlying": "A", "strike": "100", "open_interest": "5"}),
            f"{rvz.OI_LATEST_PREFIX}A105CE": json.dumps({"ts_ms": NOW - 3_600_000, "underlying": "A", "strike": "105", "open_interest": "7"}),
        }
        self.assertEqual(rvz.load_strike_oi(FakeRedis(kv), NOW), {"A": {100.0: 15.0}})

    def test_payload_unknown_is_blank(self):
        p = rvz.to_payload("A", NOW, detect(100.0, [], {}))
        self.assertEqual(p["vacuum_above"], "")
        self.assertEqual(p["vacuum_below"], "")


if __name__ == "__main__":
    unittest.main()
