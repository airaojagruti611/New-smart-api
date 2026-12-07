"""OI analysis: build-up types, smart money, max pain, CE/PE direction vote, positioning."""

from __future__ import annotations

import unittest

from app.oi_analysis import (
    OIConcentration,
    OILevel,
    RollingStat,
    classify_buildup,
    max_pain,
    oi_change,
    oi_concentration,
    oi_strength,
    pct_change,
    positioning_signal,
    smart_money_participation,
    underlying_direction,
    vote_dominant_buildup,
)


def bu(price, prev_price, oi, prev_oi, **kw):
    return classify_buildup("X", 100.0, price, prev_price, 0.0, oi, prev_oi, **kw).buildup_type


def conc(put_oi, call_oi, support=22300.0, resistance=22400.0):
    return OIConcentration(
        resistance_strikes=[], support_strikes=[],
        primary_resistance=resistance if call_oi else None,
        primary_support=support if put_oi else None,
        primary_call_oi=call_oi, primary_put_oi=put_oi,
    )


class TestStep1OIChange(unittest.TestCase):
    def test_oi_change(self):
        self.assertEqual(oi_change(108000, 100000), 8000)
        self.assertEqual(oi_change(94000, 100000), -6000)

    def test_pct_change(self):
        self.assertEqual(pct_change(110, 100), 10.0)
        self.assertIsNone(pct_change(110, 0))
        self.assertIsNone(pct_change(110, None))


class TestStep3Buildup(unittest.TestCase):
    def test_four_quadrants(self):
        self.assertEqual(bu(110, 100, 108000, 100000), "LONG_BUILDUP")     # price up, OI up
        self.assertEqual(bu(90, 100, 109000, 100000), "SHORT_BUILDUP")     # price down, OI up
        self.assertEqual(bu(110, 100, 94000, 100000), "SHORT_COVERING")    # price up, OI down
        self.assertEqual(bu(90, 100, 96000, 100000), "LONG_UNWINDING")     # price down, OI down

    def test_flat_is_neutral(self):
        self.assertEqual(bu(100, 100, 108000, 100000), "NEUTRAL")
        self.assertEqual(bu(110, 100, 100000, 100000), "NEUTRAL")

    def test_new_strike_from_zero_oi(self):
        self.assertEqual(bu(110, 100, 5000, 0), "LONG_BUILDUP")

    def test_threshold_filters_small_moves(self):
        # +0.5% price, +8% OI with a 1% price threshold -> price counts as flat
        self.assertEqual(bu(100.5, 100, 108000, 100000, price_threshold_pct=1.0), "NEUTRAL")
        self.assertEqual(bu(102, 100, 108000, 100000, price_threshold_pct=1.0), "LONG_BUILDUP")

    def test_result_fields(self):
        r = classify_buildup("NIFTY", 22400, 110, 100, 0, 108000, 100000)
        self.assertEqual((r.price_change, r.oi_change, r.oi_change_pct), (10, 8000, 8.0))


class TestStep2SmartMoney(unittest.TestCase):
    def test_oi_up_and_volume_above_avg(self):
        self.assertTrue(smart_money_participation(500, 2000, 1000))

    def test_needs_both(self):
        self.assertFalse(smart_money_participation(500, 900, 1000))   # volume not above avg
        self.assertFalse(smart_money_participation(-500, 2000, 1000))  # OI falling
        self.assertFalse(smart_money_participation(0, 2000, 1000))
        self.assertFalse(smart_money_participation(500, 1000, 1000))  # equal is not above

    def test_no_average_yet(self):
        self.assertFalse(smart_money_participation(500, 2000, None))

    def test_rolling_stat_counts_zeros(self):
        rs = RollingStat(4)
        for v in (100, 0, 0, "bad"):
            rs.push(v)
        self.assertEqual(rs.avg, 25.0)
        rs.push(-50)  # negatives clamp to 0, window drops the 100
        self.assertEqual(rs.avg, 0.0)


class TestStep4Concentration(unittest.TestCase):
    def test_brief_example(self):
        levels = [OILevel(22300, 70000, 160000), OILevel(22400, 180000, 60000)]
        c = oi_concentration(levels)
        self.assertEqual((c.primary_support, c.primary_resistance), (22300, 22400))
        self.assertEqual((c.primary_put_oi, c.primary_call_oi), (160000, 180000))

    def test_empty(self):
        c = oi_concentration([])
        self.assertIsNone(c.primary_support)
        self.assertIsNone(c.primary_resistance)


class TestStep5MaxPain(unittest.TestCase):
    def test_brute_force_match(self):
        levels = [
            OILevel(100, 500, 3000), OILevel(110, 1500, 2000), OILevel(120, 4000, 800),
            OILevel(130, 2500, 300), OILevel(140, 900, 100),
        ]

        def payout(s):
            return sum(max(s - l.strike, 0) * l.call_oi + max(l.strike - s, 0) * l.put_oi for l in levels)

        expected = min((l.strike for l in levels), key=payout)
        self.assertEqual(max_pain(levels), expected)

    def test_hand_computed(self):
        # settle 100: puts pay (110-100)*100            = 1000
        # settle 110: calls pay (110-100)*100           = 1000  (tie: first lowest wins)
        # settle 120: calls pay 20*100 + 10*1000        = 12000
        levels = [OILevel(100, 100, 0), OILevel(110, 1000, 100), OILevel(120, 0, 0)]
        self.assertEqual(max_pain(levels), 100)

    def test_heavy_put_oi_pulls_max_pain_up(self):
        levels = [OILevel(100, 0, 0), OILevel(110, 0, 0), OILevel(120, 0, 10000)]
        self.assertEqual(max_pain(levels), 120)

    def test_heavy_call_oi_pulls_max_pain_down(self):
        levels = [OILevel(100, 10000, 0), OILevel(110, 0, 0), OILevel(120, 0, 0)]
        self.assertEqual(max_pain(levels), 100)

    def test_empty(self):
        self.assertIsNone(max_pain([]))


class TestDirectionVote(unittest.TestCase):
    def test_ce_mapping(self):
        self.assertEqual(underlying_direction("CE", "LONG_BUILDUP"), 1)
        self.assertEqual(underlying_direction("CE", "SHORT_COVERING"), 1)
        self.assertEqual(underlying_direction("CE", "SHORT_BUILDUP"), -1)
        self.assertEqual(underlying_direction("CE", "LONG_UNWINDING"), -1)

    def test_pe_mapping_is_inverted(self):
        self.assertEqual(underlying_direction("PE", "LONG_BUILDUP"), -1)   # puts being bought
        self.assertEqual(underlying_direction("PE", "SHORT_COVERING"), -1)
        self.assertEqual(underlying_direction("PE", "SHORT_BUILDUP"), 1)   # puts being written
        self.assertEqual(underlying_direction("PE", "LONG_UNWINDING"), 1)

    def test_unknowns(self):
        self.assertEqual(underlying_direction("CE", "NEUTRAL"), 0)
        self.assertEqual(underlying_direction("XX", "LONG_BUILDUP"), 0)

    def test_weighted_vote(self):
        v = vote_dominant_buildup([
            ("CE", "LONG_BUILDUP", 5000),   # bull 5000
            ("PE", "SHORT_BUILDUP", 3000),  # bull 3000
            ("PE", "LONG_BUILDUP", 6000),   # bear 6000
            ("CE", "NEUTRAL", 99999),       # ignored
        ])
        self.assertEqual((v.buildup, v.bullish_weight, v.bearish_weight, v.n_voted),
                         ("LONG_BUILDUP", 8000, 6000, 3))

    def test_bearish_vote(self):
        self.assertEqual(vote_dominant_buildup([("CE", "SHORT_BUILDUP", 100)]).buildup, "SHORT_BUILDUP")

    def test_tie_or_empty_is_neutral(self):
        self.assertEqual(vote_dominant_buildup([]).buildup, "NEUTRAL")
        self.assertEqual(vote_dominant_buildup([("CE", "LONG_BUILDUP", 100),
                                                ("CE", "SHORT_BUILDUP", 100)]).buildup, "NEUTRAL")

    def test_zero_weight_ignored(self):
        self.assertEqual(vote_dominant_buildup([("CE", "LONG_BUILDUP", 0)]).n_voted, 0)


class TestOIStrength(unittest.TestCase):
    def test_put_dominant(self):
        self.assertEqual(oi_strength(conc(put_oi=120, call_oi=100)), (True, False))

    def test_call_dominant(self):
        self.assertEqual(oi_strength(conc(put_oi=100, call_oi=120)), (False, True))

    def test_balanced_is_neither(self):
        self.assertEqual(oi_strength(conc(put_oi=110, call_oi=100)), (False, False))
        self.assertEqual(oi_strength(conc(put_oi=100, call_oi=100)), (False, False))

    def test_one_side_missing(self):
        self.assertEqual(oi_strength(conc(put_oi=100, call_oi=0)), (True, False))
        self.assertEqual(oi_strength(conc(put_oi=0, call_oi=100)), (False, True))
        self.assertEqual(oi_strength(conc(put_oi=0, call_oi=0)), (False, False))

    def test_custom_ratio(self):
        self.assertEqual(oi_strength(conc(110, 100), ratio=1.05), (True, False))
        self.assertEqual(oi_strength(conc(100, 100), ratio=1.0), (True, True))


class TestStep6Positioning(unittest.TestCase):
    def test_bullish(self):
        r = positioning_signal("LONG_BUILDUP", conc(160000, 100000), spot=22350, max_pain_strike=22400)
        self.assertEqual(r.signal, "BULLISH_POSITIONING")
        self.assertIn("put_oi_support", r.reason)

    def test_short_covering_counts_as_bullish(self):
        r = positioning_signal("SHORT_COVERING", conc(160000, 100000))
        self.assertEqual(r.signal, "BULLISH_POSITIONING")

    def test_bearish(self):
        r = positioning_signal("SHORT_BUILDUP", conc(60000, 180000), spot=22350, max_pain_strike=22300)
        self.assertEqual(r.signal, "BEARISH_POSITIONING")
        self.assertIn("call_oi_resistance", r.reason)

    def test_long_unwinding_counts_as_bearish(self):
        self.assertEqual(positioning_signal("LONG_UNWINDING", conc(60000, 180000)).signal, "BEARISH_POSITIONING")

    def test_bullish_buildup_but_call_wall_bigger_is_neutral(self):
        # The brief's own example chain: 160k put vs 180k call -> put is not dominant
        r = positioning_signal("LONG_BUILDUP", conc(160000, 180000))
        self.assertEqual(r.signal, "NEUTRAL")
        self.assertIn("put_oi_not_dominant", r.reason)

    def test_balanced_chain_is_neutral_both_ways(self):
        self.assertEqual(positioning_signal("LONG_BUILDUP", conc(105000, 100000)).signal, "NEUTRAL")
        self.assertEqual(positioning_signal("SHORT_BUILDUP", conc(100000, 105000)).signal, "NEUTRAL")

    def test_no_put_oi_reason(self):
        r = positioning_signal("LONG_BUILDUP", conc(0, 100000))
        self.assertEqual(r.signal, "NEUTRAL")
        self.assertIn("no_put_oi", r.reason)

    def test_max_pain_conflict_blocks(self):
        # bullish setup but spot above max pain -> magnet pulls down
        r = positioning_signal("LONG_BUILDUP", conc(160000, 100000), spot=22450, max_pain_strike=22300)
        self.assertEqual(r.signal, "NEUTRAL")
        self.assertIn("max_pain_conflict", r.reason)
        r = positioning_signal("SHORT_BUILDUP", conc(60000, 180000), spot=22250, max_pain_strike=22400)
        self.assertEqual(r.signal, "NEUTRAL")

    def test_spot_at_max_pain_does_not_block(self):
        r = positioning_signal("LONG_BUILDUP", conc(160000, 100000), spot=22300, max_pain_strike=22300)
        self.assertEqual(r.signal, "BULLISH_POSITIONING")
        self.assertIn("max_pain_at_spot", r.reason)

    def test_neutral_buildup(self):
        self.assertEqual(positioning_signal("NEUTRAL", conc(160000, 100000)).signal, "NEUTRAL")
        self.assertEqual(positioning_signal(None, conc(160000, 100000)).signal, "NEUTRAL")

    def test_volume_tag_recorded_not_gating(self):
        a = positioning_signal("LONG_BUILDUP", conc(160000, 100000), volume_participation=True)
        b = positioning_signal("LONG_BUILDUP", conc(160000, 100000), volume_participation=False)
        self.assertEqual(a.signal, b.signal)
        self.assertIn("+volume_participation", a.reason)
        self.assertIn("no_volume_participation", b.reason)


if __name__ == "__main__":
    unittest.main()
