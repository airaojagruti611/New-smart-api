"""Smart money D (time-and-sales clustering): lot-size-aware round lots."""

from __future__ import annotations

import unittest

from app.smart_money import SmartMoneyDetector, TimeSalesCluster, is_round_lot


class TestIsRoundLot(unittest.TestCase):
    def test_stock_share_round_lots(self):
        for q in (500, 1000, 1500, 2500, 5000):
            self.assertTrue(is_round_lot(q), q)
        for q in (0, -500, 100, 499, 750, 1250):
            self.assertFalse(is_round_lot(q), q)

    def test_option_block_of_lots(self):
        # lot 75, block 10 lots = 750 units
        self.assertTrue(is_round_lot(750, lot_size=75))
        self.assertTrue(is_round_lot(1500, lot_size=75))
        self.assertFalse(is_round_lot(75, lot_size=75))    # single lot: every NFO trade is one
        self.assertFalse(is_round_lot(525, lot_size=75))   # 7 lots
        self.assertFalse(is_round_lot(500, lot_size=75))   # share rule does NOT apply to options

    def test_block_size_configurable(self):
        self.assertTrue(is_round_lot(250, lot_size=250, block_lots=1))
        self.assertTrue(is_round_lot(1250, lot_size=250, block_lots=5))
        self.assertFalse(is_round_lot(1000, lot_size=250, block_lots=5))

    def test_bad_lot_size_falls_back_to_shares(self):
        self.assertTrue(is_round_lot(1000, lot_size=0))
        self.assertTrue(is_round_lot(1000, lot_size=None))


class TestCluster(unittest.TestCase):
    def test_two_blocks_same_price_within_200ms(self):
        c = TimeSalesCluster(lot_size=75)
        self.assertIsNone(c.update(1000, 120.0, 750))
        hit = c.update(1150, 120.0, 1500)
        self.assertEqual(hit, {"price": 120.0, "prints": 2, "total_qty": 2250})

    def test_single_lots_never_cluster_for_options(self):
        c = TimeSalesCluster(lot_size=75)
        for t in range(0, 200, 20):
            self.assertIsNone(c.update(t, 120.0, 75))

    def test_too_far_apart(self):
        c = TimeSalesCluster(lot_size=75)
        c.update(1000, 120.0, 750)
        self.assertIsNone(c.update(1201, 120.0, 750))

    def test_different_price(self):
        c = TimeSalesCluster(lot_size=75)
        c.update(1000, 120.0, 750)
        self.assertIsNone(c.update(1050, 120.05, 750))

    def test_detector_passes_lot_size_through(self):
        d = SmartMoneyDetector(lot_size=75, block_lots=4)
        self.assertEqual((d.cluster.lot_size, d.cluster.block_lots), (75, 4))
        self.assertIsNone(SmartMoneyDetector().cluster.lot_size)


if __name__ == "__main__":
    unittest.main()
