"""Liquidity vacuum zones (volume profile + OI) feeding Expected Move's x0.4 multiplier."""

from __future__ import annotations

import unittest

from app.candle_types import Candle
from app.vacuum_zone import (
    classify_oi,
    detect,
    low_volume_zones,
    vacuum_for_direction,
    volume_profile,
)


def bar(i, lo, hi, v):
    return Candle(ts_ms=i * 60_000, o=lo, h=hi, l=lo, c=hi, v=v)


def two_node_session():
    """Heavy trade 1000-1004 and 1012-1016, one fast thin bar across 1004-1012."""
    cs = []
    for i in range(20):
        cs.append(bar(i, 1000.0 + (i % 4), 1001.0 + (i % 4), 10000))
    cs.append(bar(20, 1004.0, 1012.0, 800))           # vacuum leg: wide range, little volume
    for i in range(21, 41):
        cs.append(bar(i, 1012.0 + (i % 4), 1013.0 + (i % 4), 10000))
    return cs


class ProfileTest(unittest.TestCase):
    def test_volume_spread_over_range(self):
        base, bins = volume_profile([bar(0, 100.0, 102.0, 300)], 1.0)
        self.assertEqual(base, 100.0)
        self.assertEqual(bins, [100.0, 100.0, 100.0])

    def test_lvn_zone_found_between_nodes(self):
        cs = two_node_session()
        size = 1.0
        base, bins = volume_profile(cs, size)
        zones = low_volume_zones(base, bins, size, spot=1003.0, min_zone_pct=0.2)
        self.assertTrue(zones)
        z = zones[0]
        self.assertGreaterEqual(z.lo, 1004.0)
        self.assertLessEqual(z.hi, 1012.0)
        self.assertLess(z.volume_share, 0.05)


class DetectTest(unittest.TestCase):
    def test_vacuum_above_when_spot_at_top_of_lower_node(self):
        res = detect(1003.5, two_node_session(), bin_pct=0.1, near_pct=0.5, min_bars=30)
        self.assertTrue(res.vacuum_above)
        self.assertIsNotNone(res.above_zone)

    def test_oi_wall_inside_zone_blocks_vacuum(self):
        oi = {995.0: 1000, 1000.0: 1000, 1005.0: 9000, 1010.0: 1000, 1015.0: 1000, 1020.0: 1000}
        res = detect(1003.5, two_node_session(), strike_oi=oi, bin_pct=0.1, near_pct=0.5, min_bars=30)
        self.assertIn(1005.0, res.oi_walls)
        self.assertFalse(res.vacuum_above)

    def test_oi_only_thin_strikes_ahead(self):
        oi = {990.0: 50000, 1000.0: 40000, 1010.0: 5000, 1020.0: 4000, 1030.0: 40000, 1040.0: 45000}
        res = detect(1002.0, [], strike_oi=oi, lookahead_pct=2.0)
        self.assertTrue(res.vacuum_above)
        self.assertFalse(res.vacuum_below)

    def test_unknown_without_inputs(self):
        res = detect(1000.0, [], strike_oi={})
        self.assertIsNone(res.vacuum_above)
        self.assertIsNone(res.vacuum_below)

    def test_classify_oi_needs_three_strikes(self):
        self.assertEqual(classify_oi({100.0: 1.0, 105.0: 2.0}), ([], []))


class DirectionPickTest(unittest.TestCase):
    def test_pick_side(self):
        doc = {"vacuum_above": "1", "vacuum_below": "0"}
        self.assertTrue(vacuum_for_direction(doc, 3.0))
        self.assertFalse(vacuum_for_direction(doc, -2.0))
        self.assertFalse(vacuum_for_direction(doc, 0.0))
        self.assertIsNone(vacuum_for_direction(None, 3.0))
        self.assertIsNone(vacuum_for_direction({"vacuum_above": ""}, 3.0))


if __name__ == "__main__":
    unittest.main()
