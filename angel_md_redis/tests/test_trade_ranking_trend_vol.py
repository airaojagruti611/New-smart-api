"""Trade Ranking NO_TRADE veto: weak trend + high volatility (doc Dynamic SL logic)."""

from __future__ import annotations

import unittest

from app.adaptive_tsl import Snapshot, TSLConfig
from app.trade_ranking import RankConfig, TradeRankingEngine
from app.trade_ranking.portfolio import trend_vol_gate
from app.trade_ranking.sl_tsl import trend_vol
from tests.test_trade_ranking import CTX, ICFG, _cand

ENGINE = TradeRankingEngine(RankConfig(), ICFG)


class TrendVolVetoTest(unittest.TestCase):
    def test_spec_example_weak_trend_high_vol_is_no_trade(self):
        # Doc: Probability 68, Trend Weak, Intensity 52, Volatility High -> NO TRADE
        c = _cand(trend_strength="WEAK", volatility_band="HIGH")
        res = ENGINE.evaluate(c, CTX)
        self.assertEqual(res.decision, "REJECT")
        self.assertIn("WEAK_TREND_HIGH_VOL", res.reject_reasons)
        self.assertFalse(res.gates["trend_vol"])
        ranked, summary = ENGINE.rank([c], CTX)
        self.assertEqual(summary.outcome, "NO_TRADE")

    def test_strong_trend_high_vol_allowed(self):
        res = ENGINE.evaluate(_cand(trend_strength="STRONG", volatility_band="HIGH"), CTX)
        self.assertTrue(res.gates["trend_vol"])
        self.assertNotIn("WEAK_TREND_HIGH_VOL", res.reject_reasons)

    def test_weak_trend_low_vol_allowed(self):
        self.assertEqual(trend_vol_gate(_cand(trend_strength="WEAK", volatility_band="LOW"), RankConfig()), (True, ""))

    def test_unknown_is_flagged_not_blocked(self):
        res = ENGINE.evaluate(_cand(), CTX)
        self.assertTrue(res.gates["trend_vol"])
        self.assertIn("TREND_VOL_UNCHECKED", res.flags)

    def test_veto_can_be_disabled(self):
        cfg = RankConfig(veto_weak_trend_high_vol=False)
        self.assertEqual(trend_vol_gate(_cand(trend_strength="WEAK", volatility_band="HIGH"), cfg), (True, ""))

    def test_trend_vol_from_module18_snapshot(self):
        trend, band = trend_vol(Snapshot(now_ms=0), "CE", TSLConfig())
        self.assertEqual((trend, band), ("UNKNOWN", "UNKNOWN"))


if __name__ == "__main__":
    unittest.main()
