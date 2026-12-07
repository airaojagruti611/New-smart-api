"""Stock entry (all 5 must align) and exit (any 1 triggers) from the bid-ask book."""

from __future__ import annotations

import unittest

from app.microstructure import DepthLevel
from app.stock_entry_exit import StockEntryExitDetector, wall_price_range

TICK = 0.05


def ladder(top: float, qty: float, side: str, n: int = 5):
    step = -TICK if side == "bid" else TICK
    return [DepthLevel(round(top + i * step, 2), qty) for i in range(n)]


def tick(det, bid, ask, trade_price=None, trade_qty=0.0, bid_qty=200.0, ask_qty=100.0,
         bid_levels=None, ask_levels=None):
    return det.analyze(
        trade_price=trade_price,
        trade_qty=trade_qty,
        bid=bid,
        ask=ask,
        bid_levels=bid_levels if bid_levels is not None else ladder(bid, bid_qty, "bid"),
        ask_levels=ask_levels if ask_levels is not None else ladder(ask, ask_qty, "ask"),
    )


def warm_bullish(det, n=6):
    """n ticks of wide spread (100.00/100.20), buys hitting the ask, bids 2x asks."""
    for _ in range(n):
        res = tick(det, 100.00, 100.20, trade_price=100.20, trade_qty=10)
    return res


class TestEntry(unittest.TestCase):
    def test_all_five_align_triggers_entry(self):
        det = StockEntryExitDetector()
        warm_bullish(det)
        r = tick(det, 100.00, 100.05, trade_price=100.05, trade_qty=10)  # spread tightens
        self.assertEqual(r.entry_conditions, {
            "spread_below_avg": True, "bid_imbalance": True, "net_delta_positive": True,
            "no_ask_wall": True, "last_print_buy": True,
        })
        self.assertTrue(r.entry_trigger)

    def test_spread_not_below_avg_blocks_entry(self):
        det = StockEntryExitDetector()
        r = warm_bullish(det)  # spread equal to its own average
        self.assertFalse(r.entry_conditions["spread_below_avg"])
        self.assertFalse(r.entry_trigger)

    def test_first_tick_has_no_average(self):
        r = tick(StockEntryExitDetector(), 100.0, 100.05, trade_price=100.05, trade_qty=10)
        self.assertIsNone(r.spread_avg)
        self.assertFalse(r.entry_trigger)

    def test_bid_imbalance_needs_more_than_20pct(self):
        det = StockEntryExitDetector()
        warm_bullish(det)
        r = tick(det, 100.00, 100.05, trade_price=100.05, trade_qty=10, bid_qty=120, ask_qty=100)
        self.assertAlmostEqual(r.bid_imbalance_pct, 20.0)
        self.assertFalse(r.entry_conditions["bid_imbalance"])
        self.assertFalse(r.entry_trigger)

    def test_needs_five_buy_prints(self):
        det = StockEntryExitDetector()
        for _ in range(3):
            tick(det, 100.00, 100.20, trade_price=100.20, trade_qty=10)
        r = tick(det, 100.00, 100.05, trade_price=100.05, trade_qty=10)  # only 4 prints
        self.assertFalse(r.entry_conditions["net_delta_positive"])

    def test_one_sell_in_last_five_blocks_entry(self):
        det = StockEntryExitDetector()
        warm_bullish(det, 3)
        tick(det, 100.00, 100.20, trade_price=100.00, trade_qty=10)  # sell hits bid
        tick(det, 100.00, 100.20, trade_price=100.20, trade_qty=10)
        r = tick(det, 100.00, 100.05, trade_price=100.05, trade_qty=10)
        self.assertFalse(r.entry_conditions["net_delta_positive"])
        self.assertTrue(r.entry_conditions["last_print_buy"])

    def test_last_print_sell_blocks_entry(self):
        det = StockEntryExitDetector()
        warm_bullish(det)
        r = tick(det, 100.00, 100.05, trade_price=100.00, trade_qty=10)
        self.assertEqual(r.last_print_side, "SELL")
        self.assertFalse(r.entry_conditions["last_print_buy"])

    def test_quote_only_tick_keeps_last_print(self):
        det = StockEntryExitDetector()
        warm_bullish(det)
        r = tick(det, 100.00, 100.05)  # no trade
        self.assertEqual(r.last_print_side, "BUY")
        self.assertTrue(r.entry_trigger)


class TestExit(unittest.TestCase):
    def test_quiet_book_no_exit(self):
        det = StockEntryExitDetector()
        r = warm_bullish(det)
        self.assertFalse(r.exit_trigger)
        self.assertEqual(r.exit_reasons, [])

    def test_ask_imbalance_flip(self):
        det = StockEntryExitDetector()
        warm_bullish(det)
        r = tick(det, 100.00, 100.20, bid_qty=100, ask_qty=131)
        self.assertTrue(r.exit_conditions["ask_imbalance_flip"])
        self.assertTrue(r.exit_trigger)

    def test_ask_imbalance_exactly_30pct_no_exit(self):
        det = StockEntryExitDetector()
        warm_bullish(det)
        r = tick(det, 100.00, 100.20, bid_qty=100, ask_qty=130)
        self.assertFalse(r.exit_conditions["ask_imbalance_flip"])

    def test_three_sells_in_a_row(self):
        det = StockEntryExitDetector()
        warm_bullish(det)
        for i in range(3):
            r = tick(det, 100.00, 100.20, trade_price=100.00, trade_qty=10)
            self.assertEqual(r.exit_conditions["net_delta_negative"], i == 2)
        self.assertIn("net_delta_negative", r.exit_reasons)

    def test_spread_spike(self):
        det = StockEntryExitDetector()
        for _ in range(5):
            tick(det, 100.00, 100.05)
        r = tick(det, 100.00, 100.10)  # 2x the average spread
        self.assertTrue(r.exit_conditions["spread_spike"])

    def test_ask_wall_appears_near_price(self):
        det = StockEntryExitDetector()
        for _ in range(10):
            tick(det, 100.00, 100.05)
        asks = ladder(100.05, 100, "ask")
        asks[0] = DepthLevel(100.05, 1000)  # 10x its own average at the touch
        r = tick(det, 100.00, 100.05, ask_levels=asks)
        self.assertTrue(r.ask_wall_near)
        self.assertTrue(r.exit_conditions["ask_wall_appeared"])
        self.assertFalse(r.entry_conditions["no_ask_wall"])

    def test_ask_wall_far_away_ignored(self):
        det = StockEntryExitDetector()
        for _ in range(10):
            tick(det, 100.00, 100.05)
        asks = ladder(100.05, 100, "ask")
        asks[4] = DepthLevel(100.25, 1000)  # 0.20 away, beyond the range for a ₹100 stock
        r = tick(det, 100.00, 100.05, ask_levels=asks)
        self.assertFalse(r.ask_wall_near)

    def test_bid_sweep(self):
        det = StockEntryExitDetector()
        for _ in range(5):
            tick(det, 100.00, 100.05, trade_price=100.05, trade_qty=10)
        # one big sell clears 100.00, 99.95, 99.90 of the previous bid ladder
        r = tick(det, 99.85, 99.90, trade_price=99.90, trade_qty=100)
        self.assertTrue(r.sweep_sell_confirmed)
        self.assertTrue(r.exit_conditions["bid_sweep"])

    def test_bid_sweep_needs_volume_surge(self):
        det = StockEntryExitDetector()
        for _ in range(5):
            tick(det, 100.00, 100.05, trade_price=100.05, trade_qty=10)
        r = tick(det, 99.85, 99.90, trade_price=99.90, trade_qty=15)
        self.assertFalse(r.sweep_sell_confirmed)


class TestWallPriceRange(unittest.TestCase):
    def test_floor_is_two_ticks(self):
        self.assertAlmostEqual(wall_price_range(50.0), 0.10)
        self.assertAlmostEqual(wall_price_range(100.0), 0.10)

    def test_scales_with_price(self):
        self.assertAlmostEqual(wall_price_range(3000.0), 1.50)
        self.assertAlmostEqual(wall_price_range(1000.0), 0.50)

    def test_bad_price(self):
        self.assertAlmostEqual(wall_price_range(0.0), 0.10)
        self.assertAlmostEqual(wall_price_range(None), 0.10)

    def test_wall_on_expensive_stock_detected_further_out(self):
        det = StockEntryExitDetector()
        for _ in range(10):
            tick(det, 3000.00, 3000.05)
        asks = ladder(3000.05, 100, "ask")
        asks[4] = DepthLevel(3000.25, 1000)  # 0.20 away: outside ₹0.10, inside 0.05% (₹1.50)
        r = tick(det, 3000.00, 3000.05, ask_levels=asks)
        self.assertTrue(r.ask_wall_near)


if __name__ == "__main__":
    unittest.main()
