"""Expected Move brief follow-ups: ICARE uses the tighter stop, hard delta band, one trade-plan record."""

from __future__ import annotations

import json
import unittest
from dataclasses import replace

import run_icare
from app.icare import ICAREConfig, evaluate, pick_stop_points
from app.trade_structuring import StructConfig, StructInputs, delta_in_band, structure_trade
from tests.test_fix_decision_runners import MAX, NOW, FakeRedis, prob_msg, sid
from tests.test_icare import CFG, _inp, _pf
from tests.test_icare_strike_fallback import TOP, _msg, _row


class PickStopTest(unittest.TestCase):
    def test_tighter_wins_with_floor(self):
        cfg = ICAREConfig()
        # ICARE 30 pts on a 100 premium, structuring stop at 80 (20 pts) -> 20
        self.assertEqual(pick_stop_points(100.0, 30.0, 80.0, "structure", cfg), (20.0, "structuring_structure"))
        # structuring looser -> ICARE keeps its own
        self.assertEqual(pick_stop_points(100.0, 15.0, 75.0, "fixed_pct", cfg), (15.0, "icare_em"))
        # structuring tighter than the 10 % floor -> floored
        self.assertEqual(pick_stop_points(100.0, 30.0, 95.0, "structure", cfg), (10.0, "structuring_structure"))

    def test_missing_invalid_or_disabled(self):
        cfg = ICAREConfig()
        for s in (None, 0.0, 100.0, 120.0, float("nan")):
            self.assertEqual(pick_stop_points(100.0, 30.0, s, "x", cfg), (30.0, "icare_em"), s)
        off = replace(cfg, use_structure_sl=False)
        self.assertEqual(pick_stop_points(100.0, 30.0, 80.0, "structure", off), (30.0, "icare_em"))

    def test_evaluate_uses_tighter_stop_and_sizes_on_it(self):
        own = evaluate(_inp(), _pf(), CFG)                                  # adverse -12.5 -> 12.5 pts
        self.assertEqual((own.sl_points, own.sl_source, own.icare_sl_points), (12.5, "icare_em", 12.5))
        tight = evaluate(_inp(structure_stop=90.0, structure_sl_source="structure"), _pf(), CFG)
        self.assertEqual((tight.sl_points, tight.stop_loss_premium, tight.sl_source), (10.0, 90.0,
                                                                                       "structuring_structure"))
        self.assertEqual(tight.icare_sl_points, 12.5)
        self.assertLess(tight.risk_per_lot, own.risk_per_lot)


class DeltaBandTest(unittest.TestCase):
    def base(self, delta, cfg=StructConfig()):
        return structure_trade(StructInputs(side="CE", confidence=80, move_pct=1.0, delta=delta,
                                            iv=0.2, entry_premium=100.0), cfg)

    def test_hard_band(self):
        self.assertTrue(self.base(0.55).trade)
        self.assertTrue(self.base(-0.7).trade)                              # PE delta: magnitude
        self.assertEqual(self.base(0.45).reject_reasons, ["DELTA_OUT_OF_BAND"])
        self.assertEqual(self.base(0.78).reject_reasons, ["DELTA_OUT_OF_BAND"])
        self.assertEqual(self.base(0.9).reject_reasons, ["DELTA_TOO_HIGH"])  # the spec's own reason first

    def test_soft_when_disabled(self):
        self.assertTrue(self.base(0.45, StructConfig(delta_hard=False)).trade)

    def test_helper(self):
        self.assertTrue(delta_in_band("0.6"))
        self.assertFalse(delta_in_band(None))
        self.assertFalse(delta_in_band(0.71))


class RunnerTest(unittest.TestCase):
    def setUp(self):
        self.r = FakeRedis()

    def handle(self, fields):
        return run_icare.handle_message(self.r, "md:probability", sid(NOW - 1000), fields, {"TCS"},
                                        {"TCS": "IT"}, NOW, max_signal_age_ms=MAX)

    def test_structure_level_tightens_stop(self):
        # premium 20, adverse -6 -> ICARE stop 6 pts (30 %); support 2090 below spot 2100, delta 0.55:
        # structure stop = 20 - 0.55 x (2100 - (2090 - 2.1)) = 13.345 -> 6.655 pts > 25 % fixed (5 pts)
        self.r.set("md:oi:underlying:latest:TCS", json.dumps({"ts_ms": NOW, "primary_support": 2090.0}))
        p = self.handle(prob_msg(projected_premium_change_adverse="-6", spot="2100", delta="0.55"))
        self.assertEqual(p["status"], "APPROVED", p["reasons"])
        self.assertEqual((p["sl_source"], p["stop_loss_premium"], p["icare_sl_points"]),
                         ("structuring_fixed_pct", "15.0", "6.0"))

    def test_stale_structure_ignored_but_fixed_25_applies(self):
        self.r.set("md:oi:underlying:latest:TCS", json.dumps({"ts_ms": NOW - 3_600_000, "primary_support": 2099.0}))
        p = self.handle(prob_msg(projected_premium_change_adverse="-6", spot="2100", delta="0.55"))
        self.assertEqual((p["sl_source"], p["stop_loss_premium"]), ("structuring_fixed_pct", "15.0"))

    def test_icare_stop_kept_when_tighter(self):
        p = self.handle(prob_msg())                                         # adverse -2.4 -> 2.4 pts < 5
        self.assertEqual((p["sl_source"], p["stop_loss_premium"]), ("icare_em", "17.6"))

    def test_fallback_skips_out_of_band_alternative(self):
        top = [TOP[0], dict(_row(2, "TCS26OCT2100CE", 2100, 20.0), delta=0.35), _row(3, "TCS26OCT2200CE", 2200, 12.0)]
        p = self.handle(_msg(top=top))
        self.assertEqual(p["status"], "APPROVED", p["reasons"])
        self.assertEqual(p["tradingsymbol"], "TCS26OCT2200CE")              # #2 (delta 0.35) never tried
        self.assertEqual([t["tradingsymbol"] for t in json.loads(p["fallback_tried"])], ["TCS26OCT2000CE"])

    def test_trade_plan_record(self):
        p = self.handle(prob_msg(spot="2100", delta="0.55", expected_move="21", em_direction="BULLISH",
                                 expiry="2026-12-31"))
        plan = json.loads(self.r.get("md:trade:plan:latest:TCS"))
        self.assertEqual(self.r.streams["md:trade:plan"][-1], plan)
        self.assertEqual((plan["trade"], plan["type"], plan["strike"], plan["entry_price"]), ("1", "CE", "2100.0", "20.0"))
        self.assertEqual((plan["stop_loss"], plan["target_price"]), (p["stop_loss_premium"], p["target_premium"]))
        self.assertEqual((plan["underlying_target"], plan["expected_move_pct"], plan["strike_tier"]),
                         ("2121.0", "0.01", "ATM"))
        self.assertEqual((plan["trail_trigger"], plan["trail_pct"], plan["trailing_owner"]), ("24.0", "10.0", "adaptive_tsl"))
        lots = int(p["recommended_lots"])
        self.assertEqual((plan["lots"], plan["position_size"], plan["risk"]),
                         (str(lots), str(lots * 175.0), p["expected_max_loss"]))
        self.assertEqual((plan["direction"], plan["confidence"]), ("BULLISH", "80"))

    def test_trade_plan_pe_and_rejected(self):
        self.r.set("md:control:kill_switch", "1")
        self.handle(prob_msg(side="PE", spot="2100", expected_move="21"))
        plan = json.loads(self.r.get("md:trade:plan:latest:TCS"))
        self.assertEqual((plan["trade"], plan["lots"], plan["position_size"], plan["risk"]), ("0", "0", "0.0", "0"))
        self.assertEqual((plan["underlying_target"], plan["expected_move_pct"]), ("2079.0", "-0.01"))
        self.assertIn("kill_switch_active", json.loads(plan["reasons"]))


if __name__ == "__main__":
    unittest.main()
