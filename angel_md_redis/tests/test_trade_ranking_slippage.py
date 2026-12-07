"""Trade Ranking: expected execution slippage deducted from EV (brief "16. Trade Execute" §27)."""

from __future__ import annotations

import json
import time
import unittest
from dataclasses import replace

from app.order_executor.market import Quote
from app.slippage_calibration import bucket_key
from app.trade_ranking import RankConfig, TradeRankingEngine
from app.trade_ranking.slippage import round_trip_slippage_per_lot
from tests.test_trade_ranking import CTX, ENGINE, ICFG, _cand

LOT = 50.0
BOOK = Quote(ts_ms=0, bid=99.0, ask=101.0, bid_qty=500, ask_qty=500,
             bid_levels=((99.0, 500.0),), ask_levels=((101.0, 500.0),))


class RoundTripSlippageTest(unittest.TestCase):
    def test_half_spread_each_way(self):
        cost, detail = round_trip_slippage_per_lot(BOOK, 2, LOT)
        self.assertEqual(cost, 100.0)                   # (1 in + 1 out) per unit x 50
        self.assertEqual(detail["status"], "OK")

    def test_depth_impact(self):
        thin = replace(BOOK, ask_levels=((101.0, 50.0), (102.0, 500.0)))
        cost, _ = round_trip_slippage_per_lot(thin, 2, LOT)
        self.assertEqual(cost, 125.0)                   # buy vwap 101.5 -> 1.5 in + 1 out

    def test_calibration_bias_from_fills(self):
        buy_bucket = bucket_key("BUY", BOOK.spread_pct, BOOK.mid, 2 * LOT, 500.0)
        calib = {buy_bucket: {"status": "ACCEPTED", "bias_pct": 0.5}}
        self.assertEqual(round_trip_slippage_per_lot(BOOK, 2, LOT, calib)[0], 125.0)   # +0.5 % x 100 x 50
        calib[buy_bucket]["status"] = "PENDING"
        self.assertEqual(round_trip_slippage_per_lot(BOOK, 2, LOT, calib)[0], 100.0)   # only ACCEPTED counts

    def test_unpriceable_book(self):
        self.assertIsNone(round_trip_slippage_per_lot(None, 2, LOT)[0])
        self.assertIsNone(round_trip_slippage_per_lot(replace(BOOK, ask_levels=(), ask_qty=None), 2, LOT)[0])


class EVDeductionTest(unittest.TestCase):
    def test_ev_net_of_slippage(self):
        base = ENGINE.evaluate(_cand(), CTX)
        slipped = ENGINE.evaluate(_cand(slippage_cost_per_lot=100.0), CTX)
        self.assertEqual(slipped.slippage_cost, 100.0)
        self.assertAlmostEqual(slipped.expected_value, base.expected_value - 100.0 * base.feasible_lots, places=1)
        self.assertLess(slipped.ev_per_risk, base.ev_per_risk)
        self.assertIn("SLIPPAGE_UNESTIMATED", base.flags)
        self.assertNotIn("SLIPPAGE_UNESTIMATED", slipped.flags)

    def test_slippage_can_flip_ev_negative(self):
        r = ENGINE.evaluate(_cand(slippage_cost_per_lot=1_000_000.0), CTX)
        self.assertEqual(r.decision, "REJECT")
        self.assertIn("NEGATIVE_EV", r.reject_reasons)

    def test_switch_off(self):
        off = TradeRankingEngine(RankConfig(include_slippage=False), ICFG)
        a = off.evaluate(_cand(), CTX)
        b = off.evaluate(_cand(slippage_cost_per_lot=100.0), CTX)
        self.assertEqual((a.expected_value, b.slippage_cost), (b.expected_value, None))
        self.assertNotIn("SLIPPAGE_UNESTIMATED", a.flags)


class RunnerSlippageTest(unittest.TestCase):
    def test_runner_reads_book_and_calibration(self):
        import run_trade_ranking as rtr
        from tests.test_trade_ranking_runner import SECTORS, FakeRedis, prob_msg, seed_live

        rtr._last_cycle.update(sig=None, ts=0.0)
        r, now = FakeRedis(), int(time.time() * 1000)
        seed_live(r, now, "TCS", "CE", "TCS26OCT2100CE")
        r.set("md:bidask:latest:TCS26OCT2100CE", json.dumps({
            "ts_ms": str(now), "bid": "19.9", "ask": "20.1", "mid": "20", "spread_pct": "1",
            "bid_depth5_px": "19.9", "bid_depth5": "5000", "ask_depth5_px": "20.1", "ask_depth5": "5000"}))
        rtr.add_to_book(r, prob_msg("TCS", "CE", "TCS26OCT2100CE"), now - 5000)
        rtr.run_cycle(r, TradeRankingEngine(rtr.CFG, rtr.ICARE_CFG), SECTORS)
        out = json.loads(r.get("md:ranking:latest:TCS:CE"))
        self.assertAlmostEqual(float(out["rank_slippage_cost"]), 0.2 * 175, places=2)   # 0.1 each way x lot 175
        self.assertEqual(json.loads(out["ranking_json"])["expected_slippage_per_lot"], 35.0)


if __name__ == "__main__":
    unittest.main()
