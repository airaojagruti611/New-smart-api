"""Lot Sizing (ICARE + Probability) brief follow-ups: phase / hold cut-only risk multipliers,
probability calibration against the journal's score-band win rate."""

from __future__ import annotations

import unittest
from dataclasses import replace

import run_icare
import run_probability
from app.icare import ICAREConfig, evaluate, hold_multiplier, parse_mult_table, phase_multiplier
from app.trade_journal import calibrate_probability, pick_bucket, prob_band_key, update_stats
from tests.test_icare import CFG, _inp, _pf


class MultTableTest(unittest.TestCase):
    def test_parse(self):
        self.assertEqual(parse_mult_table("breakout:0.8, EXPIRY_DAY:0.5,bad,X:y"),
                         {"BREAKOUT": 0.8, "EXPIRY_DAY": 0.5})
        self.assertEqual(parse_mult_table("240:0.5,120:0.75", numeric_keys=True), ((120.0, 0.75), (240.0, 0.5)))
        self.assertEqual(parse_mult_table(""), {})

    def test_multipliers_are_cut_only(self):
        cfg = ICAREConfig(phase_risk_mult={"A": 0.6, "B": 1.5, "C": -1}, hold_risk_mult=((120.0, 0.75), (240.0, 0.5)))
        self.assertEqual([phase_multiplier(p, cfg) for p in ("a", "B", "C", "", "Z")], [0.6, 1.0, 0.0, 1.0, 1.0])
        self.assertEqual([hold_multiplier(h, cfg) for h in (None, 60, 120, 300)], [1.0, 1.0, 0.75, 0.5])

    def test_defaults_neutral(self):
        self.assertEqual((run_icare.CFG.phase_risk_mult, run_icare.CFG.hold_risk_mult), ({}, ()))


class EvaluateTest(unittest.TestCase):
    def test_default_unchanged(self):
        a = evaluate(_inp(), _pf(), CFG)
        b = evaluate(_inp(market_phase="STRONG_TREND", hold_minutes=300.0), _pf(), CFG)
        self.assertEqual((a.max_risk_allowed, a.recommended_lots), (b.max_risk_allowed, b.recommended_lots))
        self.assertEqual((b.phase_multiplier, b.hold_multiplier), (1.0, 1.0))

    def test_phase_and_hold_cut_risk(self):
        cfg = replace(CFG, phase_risk_mult={"STRONG_TREND": 0.5}, hold_risk_mult=((120.0, 0.5),))
        base = evaluate(_inp(), _pf(), CFG)
        res = evaluate(_inp(market_phase="STRONG_TREND", hold_minutes=300.0), _pf(), cfg)
        self.assertEqual((res.phase_multiplier, res.hold_multiplier), (0.5, 0.5))
        self.assertAlmostEqual(res.risk_factor, base.risk_factor * 0.25, places=4)
        self.assertAlmostEqual(res.max_risk_allowed, round(base.max_risk_allowed * 0.25, 2), places=2)
        self.assertLessEqual(res.lots_by_risk, base.lots_by_risk)
        self.assertIn("PHASE_RISK_SCALED", res.flags)
        self.assertIn("HOLD_RISK_SCALED", res.flags)

    def test_runner_reads_phase_and_hold(self):
        inp = run_icare.build_inputs({"symbol": "TCS", "market_phase": "EXPIRY_DAY", "hold_minutes": "45"}, {}, {})
        self.assertEqual((inp.market_phase, inp.hold_minutes), ("EXPIRY_DAY", 45.0))


class CalibrationTest(unittest.TestCase):
    def test_band_key(self):
        self.assertEqual([prob_band_key(v) for v in (10, 50, 74.9, 85, 100, None, "x", float("nan"))],
                         ["PROB_BAND:0-50", "PROB_BAND:50-65", "PROB_BAND:65-75", "PROB_BAND:85-101",
                          "PROB_BAND:85-101", None, None, None])

    def test_stats_gain_band_bucket_without_touching_pick_bucket(self):
        stats = {}
        for pnl in (5, -3, 4, 6):
            stats = update_stats(stats, {"symbol": "TCS", "market_phase": "X", "pnl_pct": pnl, "probability": "80"})
        self.assertEqual((stats["PROB_BAND:75-85"]["samples"], stats["PROB_BAND:75-85"]["wins"]), (4, 3))
        self.assertEqual(pick_bucket(stats, "TCS", "X", 1)[0], "SYM_PHASE:TCS|X")
        self.assertNotIn("PROB_BAND", "".join(update_stats({}, {"symbol": "T", "pnl_pct": 1})))

    def test_shrinkage(self):
        self.assertEqual(calibrate_probability({}, 80), (80.0, 0, None))
        stats = {"PROB_BAND:75-85": {"samples": 30, "wins": 15}}
        # 30 trades at 50 % with prior 30 -> halfway between 80 and 50
        self.assertEqual(calibrate_probability(stats, 80, prior=30), (65.0, 30, 50.0))
        self.assertEqual(calibrate_probability(stats, 80, prior=0), (50.0, 30, 50.0))
        self.assertEqual(calibrate_probability(stats, None), (None, 0, None))

    def test_payload_fields_record_only(self):
        stats = {"PROB_BAND:75-85": {"samples": 30, "wins": 15}}
        out = run_probability.calibration_fields(stats, 80.0, mode="shadow")
        self.assertEqual(out, {"calibrated_probability": "65.0", "calibration_samples": "30",
                               "calibration_band_win_rate": "50.0"})
        self.assertEqual(run_probability.calibration_fields(stats, 80.0, mode="off"), {})
        self.assertEqual(run_probability.CALIBRATION_MODE, "shadow")


if __name__ == "__main__":
    unittest.main()
