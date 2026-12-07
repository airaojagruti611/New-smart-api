"""Tests for Module 18 V2: market regime, IV level, market-structure stop, new-setup unblock."""

from __future__ import annotations

import unittest
from dataclasses import replace

from app.adaptive_tsl import (
    NEWS_DRIVEN,
    SIDEWAYS,
    STRONG_TRENDING,
    TRENDING,
    VOLATILE,
    Snapshot,
    TSLConfig,
    is_new_setup,
    manage,
    market_regime,
    new_trade,
    select_tsl_pct,
    structure_levels,
    structure_stop,
    volatility_score,
)
from tests.test_adaptive_tsl import STRONG, snap, trade

CFG = TSLConfig()
CFG_ACTIVE = replace(CFG, v2_active=True)


class RegimeTest(unittest.TestCase):
    def s(self, **kw) -> Snapshot:
        return snap(0, 100.0, **kw)

    def test_vix_jump_is_news_driven(self):
        reg, why = market_regime(self.s(vix_change_pct=9.0), "CE", "STRONG", CFG)
        self.assertEqual(reg, NEWS_DRIVEN)
        self.assertTrue(why[0].startswith("VIX_JUMP"))

    def test_shock_bar_is_news_driven(self):
        # ATR 0.06 % of spot; a 0.25 % one-minute bar is > 3 x ATR
        reg, why = market_regime(self.s(bar_range_pct=0.25), "CE", "STRONG", CFG)
        self.assertEqual(reg, NEWS_DRIVEN)
        self.assertIn("SHOCK_BAR", why[0])
        self.assertEqual(market_regime(self.s(bar_range_pct=0.1), "CE", "STRONG", CFG)[0], TRENDING)

    def test_high_vix_is_volatile(self):
        self.assertEqual(market_regime(self.s(vix=22.0), "CE", "STRONG", CFG)[0], VOLATILE)

    def test_sideways(self):
        self.assertEqual(market_regime(self.s(sideways=True), "CE", "STRONG", CFG)[0], SIDEWAYS)

    def test_strong_trending_needs_aligned_breadth(self):
        self.assertEqual(market_regime(self.s(breadth="BULLISH"), "CE", "STRONG", CFG)[0], STRONG_TRENDING)
        self.assertEqual(market_regime(self.s(breadth="BEARISH"), "CE", "STRONG", CFG)[0], TRENDING)
        self.assertEqual(market_regime(self.s(breadth="BEARISH"), "PE", "EXPLOSIVE", CFG)[0], STRONG_TRENDING)
        self.assertEqual(market_regime(self.s(breadth="BULLISH"), "CE", "MODERATE", CFG)[0], TRENDING)


class SelectorV2Test(unittest.TestCase):
    def test_none_regime_is_v1(self):
        for args in (("STRONG", 20.0, "LOW", 5, 10.0, False), ("MODERATE", 50.0, "MEDIUM", 5, 10.0, False),
                     ("WEAK", 80.0, "HIGH", 0, 90.0, False)):
            self.assertEqual(select_tsl_pct(*args, CFG), select_tsl_pct(*args, CFG, regime=None))

    def test_news_range(self):
        self.assertEqual(select_tsl_pct("STRONG", 0.0, "LOW", 5, 10.0, False, CFG, NEWS_DRIVEN), (15.0, "NEWS_DRIVEN"))
        # gamma explosion on expiry day still wins (wider)
        self.assertEqual(select_tsl_pct("STRONG", 100.0, "HIGH", 0, 90.0, False, CFG, NEWS_DRIVEN)[1],
                         "GAMMA_EXPLOSION")

    def test_volatile_counts_as_high_vol(self):
        pct, rule = select_tsl_pct("STRONG", 10.0, "LOW", 5, 10.0, False, CFG, VOLATILE)
        self.assertEqual(rule, "STRONG_HIGH_VOL")
        self.assertEqual(pct, 9.0)          # volatility floored at the HIGH band (70) -> middle of 8-10

    def test_strong_trending_is_tighter(self):
        p1, _ = select_tsl_pct("STRONG", 30.0, "LOW", 5, 10.0, False, CFG)
        p2, rule = select_tsl_pct("STRONG", 30.0, "LOW", 5, 10.0, False, CFG, STRONG_TRENDING)
        self.assertEqual(rule, "STRONG_TRENDING_LOW_VOL")
        self.assertLess(p2, p1)
        self.assertGreaterEqual(p2, 4.0)


class IVLevelTest(unittest.TestCase):
    def test_iv_level_used_only_in_v2(self):
        lo = snap(0, 100.0, iv_change_pct=None, iv=15.0)
        hi = snap(0, 100.0, iv_change_pct=None, iv=60.0)
        self.assertEqual(volatility_score(lo, CFG)[0], volatility_score(hi, CFG)[0])      # V1 ignores level
        self.assertLess(volatility_score(lo, CFG, True)[0], volatility_score(hi, CFG, True)[0])
        self.assertEqual(volatility_score(hi, CFG, True)[2]["iv"], 100.0)

    def test_level_and_change_are_averaged(self):
        s = snap(0, 100.0, iv_change_pct=0.0, iv=60.0)       # change -> 50, level -> 100
        self.assertEqual(volatility_score(s, CFG, True)[2]["iv"], 75.0)


class StructureTest(unittest.TestCase):
    def test_levels_side_and_order(self):
        s = snap(0, 100.0, pivots={"P": 1995.0, "R1": 2020.0, "S1": 1980.0}, fib={"0.500": 1998.0})
        names = [n for n, _ in structure_levels(s, "CE")]
        self.assertEqual(names, ["FIB_0.500", "PIVOT_P", "SWING_LOW", "PIVOT_S1"])    # all below 2000, nearest first
        self.assertEqual([n for n, _ in structure_levels(s, "PE")], ["SWING_HIGH", "PIVOT_R1"])

    def test_premium_mapped_through_delta(self):
        # spot 2000, swing low 1990 (-0.1 % buffer -> 1988.01), delta 0.5: 100 - 0.5 x 11.99 = 94.005
        s = snap(0, 100.0, delta=0.5, pivots={}, fib={})
        stop, name, level = structure_stop(100.0, s, "CE", CFG)
        self.assertEqual((name, level), ("SWING_LOW", 1990.0))
        self.assertAlmostEqual(stop, 94.005, places=3)

    def test_level_too_close_is_skipped(self):
        # 1999 leaves < 3 % room; the next level (swing low 1990) is used
        s = snap(0, 100.0, delta=0.5, pivots={"P": 1999.0}, fib={})
        self.assertEqual(structure_stop(100.0, s, "CE", CFG)[1], "SWING_LOW")

    def test_missing_delta_no_structure(self):
        self.assertEqual(structure_stop(100.0, snap(0, 100.0, delta=None), "CE", CFG), (None, None, None))

    def test_put_side_uses_resistance(self):
        s = snap(0, 100.0, delta=-0.5, pivots={}, fib={})    # swing high 2008 (+0.1 % -> 2010.008)
        stop, name, _ = structure_stop(100.0, s, "PE", CFG)
        self.assertEqual(name, "SWING_HIGH")
        self.assertAlmostEqual(stop, 100.0 - 0.5 * 10.008, places=3)


class ManageV2Test(unittest.TestCase):
    def test_shadow_keeps_v1_stop_and_records_v2(self):
        st = trade()
        ticks = [snap(1000, 100.0, delta=0.5), snap(2000, 120.0, delta=0.5, vix=25.0)]
        r1 = None
        for t in ticks:
            r1 = manage(st if r1 is None else r1.state, t, CFG)
        # same ticks without V2 inputs -> identical applied stop (V1 untouched by V2 inputs)
        r0 = None
        for t in [snap(1000, 100.0), snap(2000, 120.0)]:
            r0 = manage(trade() if r0 is None else r0.state, t, CFG)
        self.assertEqual(r1.state.stop, r0.state.stop)
        self.assertEqual(r1.output["market_regime"], VOLATILE)
        self.assertEqual(r1.output["v2_mode"], "shadow")
        self.assertIsNotNone(r1.output["v2_stop"])
        self.assertEqual(r1.state.v2_stop, r1.output["v2_stop"])

    def test_active_applies_v2_and_keeps_v1(self):
        r = None
        for t in [snap(1000, 100.0, delta=0.5, vix=25.0), snap(2000, 120.0, delta=0.5, vix=25.0)]:
            r = manage(trade() if r is None else r.state, t, CFG_ACTIVE)
        self.assertEqual(r.state.stop, r.output["v2_stop"])
        self.assertEqual(r.state.tsl_rule, r.output["v2_rule"])
        self.assertEqual(r.state.v1_stop, r.output["v1_stop"])

    def test_structure_only_tightens_after_activation(self):
        # not activated -> the ICARE stop stays even with a structure level
        r = manage(trade(), snap(1000, 103.0, delta=0.5), CFG_ACTIVE)
        self.assertEqual(r.state.stop, 70.0)

    def test_v2_never_widens_in_active(self):
        r = None
        ticks = [snap(1000, 100.0), snap(2000, 120.0, breadth="BULLISH"),
                 snap(3000, 121.0, vix_change_pct=12.0)]          # news shock would widen -> must not
        pcts = []
        for t in ticks:
            r = manage(trade() if r is None else r.state, t, CFG_ACTIVE)
            pcts.append(r.state.tsl_pct)
        self.assertLessEqual(pcts[2], pcts[1])
        self.assertEqual(r.output["market_regime"], NEWS_DRIVEN)

    def test_v2_exit_uses_v2_stop(self):
        r = None
        for t in [snap(1000, 100.0, delta=0.5), snap(2000, 120.0, delta=0.5), snap(3000, 112.0, delta=0.5)]:
            r = manage(trade() if r is None else r.state, t, CFG_ACTIVE)
        self.assertEqual(r.output["status"], "EXIT")


class NewSetupTest(unittest.TestCase):
    BLOCK = {"ts_ms": 1_000, "level": "R1", "chain_id": "C1"}

    def test_different_level_after_block(self):
        ok, why = is_new_setup(self.BLOCK, {"entry_level": "R2", "entry_bar_ts_ms": "2000"}, 3000)
        self.assertTrue(ok)
        self.assertEqual(why, "NEW_LEVEL:R1->R2")

    def test_same_level_stays_blocked(self):
        self.assertEqual(is_new_setup(self.BLOCK, {"entry_level": "r1", "entry_bar_ts_ms": "2000"}, 3000),
                         (False, "SAME_LEVEL"))

    def test_signal_before_block(self):
        self.assertEqual(is_new_setup(self.BLOCK, {"entry_level": "R2", "entry_bar_ts_ms": "500"}, 3000)[1],
                         "SIGNAL_BEFORE_BLOCK")

    def test_reentry_never_unblocks(self):
        self.assertFalse(is_new_setup(self.BLOCK, {"entry_level": "R2", "reentry": "1"}, 3000)[0])

    def test_missing_level_stays_blocked(self):
        self.assertEqual(is_new_setup(self.BLOCK, {"entry_bar_ts_ms": "2000"}, 3000)[1], "NO_LEVEL")


class IcareBlockTest(unittest.TestCase):
    def test_block_removed_on_new_setup(self):
        import json
        import run_icare

        class R:
            def __init__(self):
                self.d = {"md:tsl:block:SBIN:CE": json.dumps({"ts_ms": 1000, "level": "R1"})}

            def get(self, k):
                return self.d.get(k)

            def delete(self, k):
                self.d.pop(k, None)

        r = R()
        self.assertTrue(run_icare.block_active(r, "SBIN", "CE", {"entry_level": "R1", "entry_bar_ts_ms": "2000"}, 3000))
        self.assertIn("md:tsl:block:SBIN:CE", r.d)
        self.assertFalse(run_icare.block_active(r, "SBIN", "CE", {"entry_level": "R2", "entry_bar_ts_ms": "2000"}, 3000))
        self.assertNotIn("md:tsl:block:SBIN:CE", r.d)
        self.assertFalse(run_icare.block_active(r, "TCS", "CE", {}, 3000))


if __name__ == "__main__":
    unittest.main()
