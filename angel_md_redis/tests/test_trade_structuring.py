"""Trade Structuring Engine: spec rejects, strike tier, smart SL, trailing, sizing."""

from __future__ import annotations

import unittest
from dataclasses import dataclass

from app.trade_structuring import (
    StructConfig,
    StructInputs,
    move_pct_from_em,
    pick_tier_candidate,
    position_size,
    smart_stop_loss,
    strike_tier,
    structure_trade,
    trailing_stop,
)


def inp(**kw):
    base = dict(side="CE", confidence=78, move_pct=1.8, delta=0.62, iv=0.22,
                entry_premium=120.0, spot=22800.0, structure_level=None, capital=150000.0)
    base.update(kw)
    return StructInputs(**base)


class TierTest(unittest.TestCase):
    def test_spec_tiers(self):
        self.assertEqual(strike_tier(1.8), "ITM")     # > 1.5
        self.assertEqual(strike_tier(1.5), "ATM")     # boundary: not > 1.5
        self.assertEqual(strike_tier(1.0), "ATM")
        self.assertEqual(strike_tier(0.5), "NO_TRADE")
        self.assertEqual(strike_tier(0.3), "NO_TRADE")
        self.assertEqual(strike_tier(-1.8), "ITM")    # magnitude
        self.assertEqual(strike_tier(None), "NO_TRADE")

    def test_em_decimal_conversion(self):
        # Spec engine output expected_move_pct 0.018 -> 1.8 %
        self.assertAlmostEqual(move_pct_from_em(0.018), 1.8)
        self.assertAlmostEqual(move_pct_from_em(-0.007), 0.7)
        self.assertIsNone(move_pct_from_em(""))

    def test_pick_tier_prefers_delta_band(self):
        @dataclass
        class C:
            strike_bucket: str
            delta: float
        cands = [C("OTM1", 0.40), C("ITM2", 0.80), C("ITM1", 0.66), C("ATM", 0.52)]
        self.assertEqual(pick_tier_candidate(cands, "ITM"), 2)
        self.assertEqual(pick_tier_candidate(cands, "ATM"), 3)
        self.assertIsNone(pick_tier_candidate([C("OTM1", 0.4)], "ITM"))


class RejectTest(unittest.TestCase):
    def test_spec_example_trades(self):
        d = structure_trade(inp())
        self.assertTrue(d.trade, d.reject_reasons)
        self.assertEqual(d.strike_tier, "ITM")
        # Spec final output: entry 120, stop 90, risk 1500
        self.assertEqual(d.stop_loss, 90.0)
        self.assertEqual(d.risk, 1500.0)
        self.assertEqual(d.position_size, 50)          # 1500 / (120 x 25%)
        self.assertEqual(d.trail_trigger_premium, 144.0)

    def test_each_reject(self):
        self.assertIn("LOW_CONFIDENCE", structure_trade(inp(confidence=59.9)).reject_reasons)
        self.assertNotIn("LOW_CONFIDENCE", structure_trade(inp(confidence=60)).reject_reasons)
        self.assertIn("SMALL_EXPECTED_MOVE", structure_trade(inp(move_pct=0.4)).reject_reasons)
        self.assertIn("DELTA_TOO_HIGH", structure_trade(inp(delta=0.86)).reject_reasons)
        self.assertIn("DELTA_TOO_HIGH", structure_trade(inp(side="PE", delta=-0.9)).reject_reasons)
        self.assertNotIn("DELTA_TOO_HIGH", structure_trade(inp(delta=0.85)).reject_reasons)
        self.assertIn("IV_TOO_HIGH", structure_trade(inp(iv=0.95)).reject_reasons)
        self.assertIn("IV_RANK_TOO_HIGH", structure_trade(inp(iv_rank=95)).reject_reasons)

    def test_move_exactly_half_percent_is_no_trade_tier(self):
        d = structure_trade(inp(move_pct=0.5))
        self.assertFalse(d.trade)
        self.assertIn("NO_TRADE_TIER", d.reject_reasons)

    def test_missing_inputs_fail_closed(self):
        d = structure_trade(inp(confidence=None, move_pct=None, delta=None, iv=None))
        self.assertFalse(d.trade)
        for r in ("MISSING_CONFIDENCE", "MISSING_EXPECTED_MOVE", "MISSING_DELTA"):
            self.assertIn(r, d.reject_reasons)
        self.assertIn("IV_UNCHECKED", d.flags)


class StopLossTest(unittest.TestCase):
    def test_structure_tighter_than_fixed(self):
        # CE, spot 22800, support 22790, buffer 0.1% (22.8) -> dist 32.8, delta 0.6 -> 19.68 pts < 30
        sl, src = smart_stop_loss(120.0, "CE", 22800.0, 0.6, 22790.0)
        self.assertEqual(src, "structure")
        self.assertAlmostEqual(sl, 120.0 - 0.6 * 32.8, places=2)

    def test_structure_wider_than_fixed_keeps_fixed(self):
        # support 22760 -> 37.68 pts of premium risk > 25% (30 pts): min() keeps the fixed SL
        self.assertEqual(smart_stop_loss(120.0, "CE", 22800.0, 0.6, 22760.0), (90.0, "fixed_pct"))

    def test_fixed_when_structure_far(self):
        sl, src = smart_stop_loss(120.0, "CE", 22800.0, 0.6, 22500.0)
        self.assertEqual((sl, src), (90.0, "fixed_pct"))

    def test_put_uses_resistance_above(self):
        sl, src = smart_stop_loss(100.0, "PE", 1000.0, -0.5, 1010.0)
        # dist = 1010 + 1 - 1000 = 11 -> 100 - 5.5
        self.assertEqual((sl, src), (94.5, "structure"))

    def test_level_on_wrong_side_ignored(self):
        self.assertEqual(smart_stop_loss(120.0, "CE", 22800.0, 0.6, 22900.0), (90.0, "fixed_pct"))

    def test_structure_sl_in_decision(self):
        d = structure_trade(inp(structure_level=22790.0, delta=0.6))
        self.assertEqual(d.sl_source, "structure")
        self.assertLess(d.sl_pct, 25.0)


class TrailSizeTest(unittest.TestCase):
    def test_trail_arms_after_20pct(self):
        self.assertEqual(trailing_stop(100.0, 115.0, 75.0), (75.0, False))
        self.assertEqual(trailing_stop(100.0, 130.0, 75.0), (117.0, True))     # 10% below peak
        self.assertEqual(trailing_stop(100.0, 130.0, 75.0, gamma_turning_down=True), (123.5, True))

    def test_trail_never_loosens(self):
        self.assertEqual(trailing_stop(100.0, 125.0, 120.0)[0], 120.0)

    def test_size_floors_to_lots(self):
        qty, risk = position_size(150000.0, 120.0, 90.0, lot_size=15)
        self.assertEqual((qty, risk), (45, 1500.0))
        self.assertEqual(position_size(None, 120.0, 90.0), (None, None))


if __name__ == "__main__":
    unittest.main()


class DirectionMismatchTest(unittest.TestCase):
    def test_ce_needs_bullish_forecast(self):
        self.assertNotIn("DIRECTION_MISMATCH", structure_trade(inp(side="CE", em_move_signed=0.012)).reject_reasons)
        d = structure_trade(inp(side="CE", em_move_signed=-0.012))
        self.assertFalse(d.trade)
        self.assertIn("DIRECTION_MISMATCH", d.reject_reasons)

    def test_pe_needs_bearish_forecast(self):
        self.assertNotIn("DIRECTION_MISMATCH", structure_trade(inp(side="PE", em_move_signed=-0.012)).reject_reasons)
        self.assertIn("DIRECTION_MISMATCH", structure_trade(inp(side="PE", em_move_signed=0.012)).reject_reasons)

    def test_zero_move_is_mismatch(self):
        self.assertIn("DIRECTION_MISMATCH", structure_trade(inp(side="CE", em_move_signed=0.0)).reject_reasons)

    def test_unsigned_callers_unchanged(self):
        self.assertNotIn("DIRECTION_MISMATCH", structure_trade(inp(side="CE")).reject_reasons)
