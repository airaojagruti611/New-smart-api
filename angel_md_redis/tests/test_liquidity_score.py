"""Liquidity Score module: entry size, score/bands, scale-out matrix and its 5 conditions."""

from __future__ import annotations

import unittest

from app.liquidity_score import (
    ContractDayHist,
    VolumeRateTracker,
    _confidence_multiplier,
    apply_band_to_entry,
    classify_score_band,
    classify_vol_oi,
    compute_liquidity_score,
    degradation_exit_floor,
    depth_component,
    entry_size,
    estimate_opening_ratio,
    expected_oi_change,
    gamma_speed_bump_strikes,
    net_delta_is_flattening,
    oi_cluster_targets,
    oi_expansion_component,
    oi_rank_component,
    participation_dropping,
    qty_to_lots,
    scale_out_decision,
    spread_component,
    spread_degradation_multiplier,
    vol_oi_component,
)


class TestModule1EntrySize(unittest.TestCase):
    def test_min_of_three_caps(self):
        # OI 8000 -> 120; ADV 4000 -> 200; bid top3 50 -> 500 => OI cap wins
        e = entry_size(oi=8000, avg_daily_volume=4000, today_volume=8000, bid_top3_size=50, spread_ratio=0.9)
        self.assertEqual((e.oi_cap, e.volume_cap, e.depth_cap), (120.0, 200.0, 500.0))
        self.assertEqual(e.max_safe_entry, 120.0)

    def test_depth_cap_can_win(self):
        e = entry_size(oi=100000, avg_daily_volume=100000, today_volume=0, bid_top3_size=3, spread_ratio=1.0)
        self.assertEqual(e.max_safe_entry, 30.0)

    def test_volume_cap_falls_back_to_today(self):
        e = entry_size(oi=100000, avg_daily_volume=None, today_volume=1000, bid_top3_size=1000, spread_ratio=1.0)
        self.assertEqual(e.volume_cap, 50.0)

    def test_no_oi_blocks(self):
        e = entry_size(oi=0, avg_daily_volume=1000, today_volume=1000, bid_top3_size=100, spread_ratio=1.0)
        self.assertEqual((e.max_safe_entry, e.final_entry_size, e.reason), (0.0, 0.0, "no_oi"))

    def test_zero_cap_is_hard_block(self):
        e = entry_size(oi=1000, avg_daily_volume=1000, today_volume=1000, bid_top3_size=0, spread_ratio=1.0)
        self.assertEqual((e.max_safe_entry, e.reason), (0.0, "no_liquidity_data"))

    def test_final_applies_confidence(self):
        # vol/oi 1.2 + spread 0.9 -> 1.0 ; vol/oi 1.2 + spread 1.6 -> 0.4
        e = entry_size(oi=1000, avg_daily_volume=1000, today_volume=1200, bid_top3_size=100, spread_ratio=0.9)
        self.assertEqual(e.confidence_multiplier, 1.0)
        self.assertEqual(e.final_entry_size, e.max_safe_entry)
        e = entry_size(oi=1000, avg_daily_volume=1000, today_volume=1200, bid_top3_size=100, spread_ratio=1.6)
        self.assertEqual(e.confidence_multiplier, 0.4)


class TestConfidenceAndVolOI(unittest.TestCase):
    def test_table_rows(self):
        self.assertEqual(_confidence_multiplier(1.2, 0.9), 1.0)
        self.assertEqual(_confidence_multiplier(0.7, 1.2), 0.7)
        self.assertEqual(_confidence_multiplier(0.3, 1.8), 0.4)
        self.assertEqual(_confidence_multiplier(0.1, 2.5), 0.2)

    def test_conservative_when_columns_disagree(self):
        self.assertEqual(_confidence_multiplier(1.2, 2.5), 0.2)   # great vol/oi, awful spread
        self.assertEqual(_confidence_multiplier(0.1, 0.5), 0.2)   # stale, tight spread

    def test_unusual_vol_oi_capped_to_probe(self):
        self.assertEqual(_confidence_multiplier(3.5, 0.5), 0.2)

    def test_missing_inputs_probe(self):
        self.assertEqual(_confidence_multiplier(None, 0.5), 0.2)
        self.assertEqual(_confidence_multiplier(1.2, None), 0.2)

    def test_vol_oi_classes(self):
        self.assertEqual(classify_vol_oi(None), "NO_DATA")
        self.assertEqual(classify_vol_oi(0.05), "STALE")
        self.assertEqual(classify_vol_oi(0.3), "NORMAL")
        self.assertEqual(classify_vol_oi(1.0), "ACTIVE")
        self.assertEqual(classify_vol_oi(2.0), "HOT")
        self.assertEqual(classify_vol_oi(3.5), "UNUSUAL")


class TestExpectedOI(unittest.TestCase):
    def test_opening_ratio(self):
        self.assertEqual(estimate_opening_ratio(1.2, None), 0.65)
        self.assertEqual(estimate_opening_ratio(0.2, None), 0.40)
        self.assertEqual(estimate_opening_ratio(0.5, None), 0.50)
        self.assertEqual(estimate_opening_ratio(0.84, True), 0.40)    # moving toward strike -> closing
        self.assertEqual(estimate_opening_ratio(0.84, False), 0.60)
        self.assertEqual(estimate_opening_ratio(None, None), 0.50)

    def test_brief_example(self):
        # NVDA: OI 5000 + 4200 x 0.65 = 7730
        self.assertEqual(expected_oi_change(5000, 4200, 0.65), 7730.0)

    def test_qty_to_lots(self):
        self.assertEqual(qty_to_lots(1500, 75), 20.0)
        self.assertEqual(qty_to_lots(1500, 0), 1500.0)
        self.assertEqual(qty_to_lots(None, 75), 0.0)


class TestScore(unittest.TestCase):
    def test_component_maxima(self):
        self.assertEqual(vol_oi_component(1.0), 30.0)
        self.assertEqual(spread_component(1.0), 25.0)
        self.assertEqual(oi_rank_component(1, 10), 20.0)
        self.assertEqual(oi_expansion_component(1000, 1200), 15.0)
        self.assertEqual(depth_component(50, 50), 10.0)

    def test_component_floors(self):
        self.assertEqual(vol_oi_component(None), 0.0)
        self.assertEqual(spread_component(2.0), 0.0)
        self.assertEqual(spread_component(None), 0.0)
        self.assertEqual(oi_rank_component(None, 10), 0.0)
        self.assertEqual(oi_expansion_component(0, 100), 0.0)
        self.assertEqual(depth_component(0, 50), 0.0)

    def test_vol_oi_peaks_in_active_band(self):
        self.assertLess(vol_oi_component(0.05), vol_oi_component(0.3))
        self.assertLess(vol_oi_component(0.3), vol_oi_component(1.0))
        self.assertGreater(vol_oi_component(1.0), vol_oi_component(2.5))
        self.assertLessEqual(vol_oi_component(5.0), 12.0)

    def test_hot_vol_oi_discounts_expansion(self):
        self.assertLess(oi_expansion_component(1000, 1200, vol_oi=3.5), oi_expansion_component(1000, 1200, vol_oi=1.0))

    def test_bands(self):
        self.assertEqual(classify_score_band(75), "GREEN")
        self.assertEqual(classify_score_band(74.99), "YELLOW")
        self.assertEqual(classify_score_band(50), "YELLOW")
        self.assertEqual(classify_score_band(49.99), "ORANGE")
        self.assertEqual(classify_score_band(25), "ORANGE")
        self.assertEqual(classify_score_band(24.99), "RED")

    def test_band_sizing(self):
        e = entry_size(oi=10000, avg_daily_volume=10000, today_volume=10000, bid_top3_size=100, spread_ratio=0.9)
        base = e.max_safe_entry * e.confidence_multiplier
        self.assertEqual(apply_band_to_entry(e, "GREEN").final_entry_size, round(base, 2))
        self.assertEqual(apply_band_to_entry(e, "YELLOW").final_entry_size, round(base * 0.6, 2))
        self.assertEqual(apply_band_to_entry(e, "ORANGE").final_entry_size, round(base * 0.2, 2))
        red = apply_band_to_entry(e, "RED")
        self.assertEqual((red.final_entry_size, red.reason), (0.0, "red_do_not_enter"))

    def test_full_score_is_green(self):
        e = entry_size(oi=1000, avg_daily_volume=1000, today_volume=1000, bid_top3_size=50, spread_ratio=1.0)
        res = compute_liquidity_score(vol_oi=1.0, spread_ratio=1.0, oi_rank=1, chain_size=10,
                                      current_oi=1000, expected_oi=1200, bid_top3=50, chain_max_bid_top3=50, entry=e)
        self.assertEqual((res.score, res.band), (100.0, "GREEN"))

    def test_dead_strike_is_red(self):
        e = entry_size(oi=1000, avg_daily_volume=None, today_volume=0, bid_top3_size=0, spread_ratio=3.0)
        res = compute_liquidity_score(vol_oi=0.0, spread_ratio=3.0, oi_rank=10, chain_size=10,
                                      current_oi=1000, expected_oi=1000, bid_top3=0, chain_max_bid_top3=50, entry=e)
        self.assertEqual(res.band, "RED")
        self.assertEqual(res.entry_size.final_entry_size, 0.0)


class TestModule2Methods(unittest.TestCase):
    def test_method_a_top3_clusters(self):
        rows = [(187.5, 6200), (190.0, 9800), (192.5, 3100), (195.0, 1000)]
        c = oi_cluster_targets(rows)
        self.assertEqual([(x.strike, x.rank) for x in c], [(190.0, 1), (187.5, 2), (192.5, 3)])
        self.assertEqual(len(oi_cluster_targets(rows, top_n=2)), 2)

    def test_method_b_gamma_bumps(self):
        self.assertEqual(gamma_speed_bump_strikes({100: 25.0, 110: 20.0, 120: None, 90: 50.0}), [90, 100])

    def test_method_c_measured_spread(self):
        self.assertEqual(spread_degradation_multiplier(7.5, 5.0), 1.5)
        self.assertEqual(spread_degradation_multiplier(None, 5.0), 1.0)
        self.assertEqual(spread_degradation_multiplier(7.5, 0), 1.0)

    def test_method_c_floor(self):
        self.assertEqual(degradation_exit_floor(1.4), 0)
        self.assertEqual(degradation_exit_floor(1.5), 25)
        self.assertEqual(degradation_exit_floor(1.8), 40)
        self.assertEqual(degradation_exit_floor(2.75), 65)


class TestCondition4Participation(unittest.TestCase):
    def test_needs_two_windows_of_history(self):
        t = VolumeRateTracker(window_sec=300)
        t.observe("X", 0, 100)
        t.observe("X", 400, 200)
        self.assertEqual(t.window_volumes("X", 400), (None, None))

    def test_window_volumes(self):
        t = VolumeRateTracker(window_sec=300)
        for ts, cv in ((0, 0), (300, 100), (600, 130)):
            t.observe("X", ts, cv)
        self.assertEqual(t.window_volumes("X", 600), (30.0, 100.0))

    def test_dropping(self):
        self.assertTrue(participation_dropping(30, 100))     # -70%
        self.assertTrue(participation_dropping(70, 100))     # -30% exactly
        self.assertFalse(participation_dropping(71, 100))
        self.assertFalse(participation_dropping(150, 100))   # rising
        self.assertFalse(participation_dropping(None, 100))
        self.assertFalse(participation_dropping(0, 0))

    def test_cum_volume_rising_steadily_is_not_dropping(self):
        # old eval-to-eval Vol/OI rule could never see this as a drop either,
        # but a steady pace must not read as "participants leaving"
        t = VolumeRateTracker(window_sec=300)
        for ts in range(0, 901, 3):
            t.observe("X", ts, ts * 2.0)
        recent, prior = t.window_volumes("X", 900)
        self.assertEqual((recent, prior), (600.0, 600.0))
        self.assertFalse(participation_dropping(recent, prior))

    def test_new_session_resets(self):
        t = VolumeRateTracker(window_sec=300)
        for ts, cv in ((0, 0), (300, 500), (600, 900)):
            t.observe("X", ts, cv)
        t.observe("X", 700, 10)   # cumulative volume went backwards -> new day
        self.assertEqual(t.window_volumes("X", 700), (None, None))

    def test_out_of_order_sample_ignored(self):
        t = VolumeRateTracker(window_sec=300)
        t.observe("X", 100, 10)
        t.observe("X", 50, 20)
        self.assertEqual(len(t._samples["X"]), 1)


class TestCondition5Flattening(unittest.TestCase):
    def test_recent_directional_then_neutral(self):
        self.assertTrue(net_delta_is_flattening("NEUTRAL", "UP", previous_age_sec=30))
        self.assertTrue(net_delta_is_flattening("NEUTRAL", "DOWN", previous_age_sec=120))

    def test_old_directional_is_not_flattening(self):
        # the bug: a morning UP used to flag every later NEUTRAL all day
        self.assertFalse(net_delta_is_flattening("NEUTRAL", "UP", previous_age_sec=121))
        self.assertFalse(net_delta_is_flattening("NEUTRAL", "UP", previous_age_sec=6 * 3600))

    def test_still_directional_or_never_directional(self):
        self.assertFalse(net_delta_is_flattening("UP", "UP", previous_age_sec=5))
        self.assertFalse(net_delta_is_flattening("NEUTRAL", "", previous_age_sec=None))
        self.assertFalse(net_delta_is_flattening("NEUTRAL", None))


class TestScaleOutMatrix(unittest.TestCase):
    def decide(self, n_true, **kw):
        flags = [True] * n_true + [False] * (5 - n_true)
        return scale_out_decision(
            price_near_top_oi_strike=flags[0],
            spread_ratio_vs_avg=1.5 if flags[1] else 1.0,
            next_strike_oi_is_wall=flags[2],
            vol_oi_dropping=flags[3],
            net_delta_flattening=flags[4],
            in_position=True,
            **kw,
        )

    def test_tranches(self):
        self.assertEqual([self.decide(n).exit_pct for n in range(6)], [0, 0, 25, 40, 65, 65])

    def test_red_forces_full_exit(self):
        d = self.decide(0, band="RED")
        self.assertEqual((d.exit_pct, d.reason), (100, "red_force_exit"))

    def test_yellow_caps_at_40(self):
        d = self.decide(4, band="YELLOW")
        self.assertEqual(d.exit_pct, 40)
        self.assertIn("yellow_2_tranche_cap", d.reason)

    def test_method_c_floor_lifts_tranche(self):
        d = self.decide(0, degradation_mult=1.8)
        self.assertEqual(d.exit_pct, 40)
        self.assertTrue(d.reason.startswith("method_c_degradation"))

    def test_gamma_bump_counts_as_near_strike(self):
        d = scale_out_decision(False, 1.0, False, False, False, approaching_gamma_bump=True)
        self.assertTrue(d.conditions["near_top_oi_strike"])

    def test_advisory_when_not_in_position(self):
        d = scale_out_decision(True, 1.5, False, False, False, in_position=False)
        self.assertTrue(d.advisory)
        self.assertTrue(d.reason.endswith("_advisory"))


class TestDayHist(unittest.TestCase):
    def test_overnight_jump_and_adv(self):
        h = ContractDayHist()
        h.observe("X", oi=1000, vol=500, day="2026-12-01")
        h.observe("X", oi=1100, vol=700, day="2026-12-02")
        h.observe("X", oi=1320, vol=50, day="2026-12-03")
        self.assertEqual(h.overnight_jump_pct("X", 1320, day="2026-12-03"), (20.0, "prev_day"))
        self.assertEqual(h.adv("X", day="2026-12-03"), 600.0)

    def test_session_open_fallback(self):
        h = ContractDayHist()
        h.observe("X", oi=1000, vol=0, day="2026-12-03")
        h.observe("X", oi=1250, vol=10, day="2026-12-03")
        self.assertEqual(h.overnight_jump_pct("X", 1250, day="2026-12-03"), (25.0, "session_open"))
        self.assertIsNone(h.adv("X", day="2026-12-03"))


if __name__ == "__main__":
    unittest.main()
