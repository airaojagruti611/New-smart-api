"""Greeks Regime (4-phase scoring matrix, Phase 4 Markdown, Participation Score)."""

from __future__ import annotations

import unittest

from app.greeks_regime import (
    PHASE_WEIGHTS,
    GreeksRegimeTracker,
    RegimeSnapshot,
    SideGreeks,
    adjust_confidence,
    classify,
    compute_features,
    markdown_rule,
    participation_score,
)


def snap(ts, spot, ce, pe):
    return RegimeSnapshot(ts_ms=ts, spot=spot, ce=SideGreeks("X25CE", **ce), pe=SideGreeks("X25PE", **pe))


BASE_CE = dict(delta=0.50, gamma=0.010, theta=-1.5, vega=4.0, iv=20.0, oi=100000)
BASE_PE = dict(delta=-0.50, gamma=0.010, theta=-1.5, vega=4.0, iv=20.0, oi=100000)


def feats(ce=None, pe=None, spot0=1000.0, spot1=1000.0):
    c1 = {**BASE_CE, **(ce or {})}
    p1 = {**BASE_PE, **(pe or {})}
    return compute_features(snap(0, spot0, BASE_CE, BASE_PE), snap(300_000, spot1, c1, p1))


class MatrixTest(unittest.TestCase):
    def test_spec_matrix_values(self):
        self.assertEqual(PHASE_WEIGHTS["ACCUMULATION"]["gamma"], 30)
        self.assertEqual(PHASE_WEIGHTS["MARKUP"]["delta"], 35)
        self.assertEqual(PHASE_WEIGHTS["DISTRIBUTION"]["theta"], 35)
        self.assertEqual(PHASE_WEIGHTS["MARKDOWN"]["oi"], 20)
        # Spec Markdown column sums to 140 — scoring renormalises per column.
        self.assertEqual(sum(PHASE_WEIGHTS["MARKDOWN"].values()), 140)
        for p in ("ACCUMULATION", "MARKUP", "DISTRIBUTION"):
            self.assertEqual(sum(PHASE_WEIGHTS[p].values()), 100)


class PhaseTest(unittest.TestCase):
    def test_accumulation_quiet_price_oi_up_gamma_up(self):
        # Spec Phase 1: delta creeping (0.40 -> 0.50 over a session = ~0.005 per 5 min),
        # gamma rising, vega stable, OI up, price flat. Sizes are realistic 5-minute
        # moves (2026-12-04 calibration), not whole-session moves.
        f = compute_features(
            snap(0, 1000.0, dict(BASE_CE, delta=0.495), dict(BASE_PE, delta=-0.497)),
            snap(300_000, 1000.1, dict(BASE_CE, delta=0.50, gamma=0.0103, iv=20.05, oi=103000),
                 dict(BASE_PE, delta=-0.50, gamma=0.0103, iv=20.05, oi=103000)),
        )
        r = classify(f)
        self.assertEqual(r.regime, "ACCUMULATION")
        self.assertGreater(r.accumulation_probability, 25.0)
        self.assertGreater(r.breakout_readiness, 50.0)

    def test_markup_call_delta_rising_iv_up_price_up(self):
        # Spec Phase 2: call delta 0.50 -> 0.65, IV expands, call OI up, put OI unwinds.
        r = classify(feats(
            ce=dict(delta=0.65, gamma=0.011, iv=22.0, oi=112000),
            pe=dict(delta=-0.35, gamma=0.009, iv=22.0, oi=92000),
            spot1=1012.0,
        ))
        self.assertEqual(r.regime, "MARKUP")
        self.assertGreater(r.trend_strength, 60.0)
        self.assertGreater(r.momentum_score, 50.0)
        self.assertGreater(r.premium_expansion, 50.0)

    def test_distribution_delta_rolls_over_iv_crush(self):
        # Spec Phase 3: delta 0.90 -> 0.85 -> 0.75, IV contracts, theta accelerates.
        f = compute_features(
            snap(0, 1050.0, dict(BASE_CE, delta=0.90, gamma=0.006, theta=-1.0), BASE_PE),
            snap(300_000, 1049.0, dict(BASE_CE, delta=0.80, gamma=0.004, theta=-1.3, iv=18.0, oi=95000),
                 dict(BASE_PE, delta=-0.50, gamma=0.008, theta=-1.3, iv=18.0, oi=100000)),
        )
        r = classify(f)
        self.assertEqual(r.regime, "DISTRIBUTION")
        self.assertGreater(r.exit_readiness, 50.0)
        self.assertGreater(r.distribution_probability, 25.0)

    def test_markdown_rule_put_delta_up_call_collapse_put_oi_up(self):
        # Spec Phase 4: put delta rises, call delta collapses, put OI increases.
        f = feats(
            ce=dict(delta=0.30, gamma=0.009, iv=24.0, oi=90000),
            pe=dict(delta=-0.70, gamma=0.014, iv=24.0, oi=115000),
            spot1=985.0,
        )
        self.assertTrue(markdown_rule(f))
        r = classify(f)
        self.assertEqual(r.regime, "MARKDOWN")
        self.assertTrue(r.markdown_rule)
        self.assertEqual(max(r.scores, key=lambda k: r.scores[k] or 0), "MARKDOWN")

    def test_markdown_rule_needs_all_three_legs(self):
        # Put OI falling -> not the Phase 4 signature.
        f = feats(ce=dict(delta=0.30), pe=dict(delta=-0.70, oi=95000), spot1=985.0)
        self.assertFalse(markdown_rule(f))

    def test_missing_everything_is_no_data(self):
        empty = RegimeSnapshot(ts_ms=0, spot=None)
        r = classify(compute_features(empty, RegimeSnapshot(ts_ms=1, spot=None)))
        self.assertEqual(r.regime, "NO_DATA")

    def test_strike_roll_drops_side_features(self):
        a = RegimeSnapshot(0, 1000.0, SideGreeks("X25CE", **BASE_CE), SideGreeks("X25PE", **BASE_PE))
        b = RegimeSnapshot(1, 1010.0, SideGreeks("X26CE", **dict(BASE_CE, delta=0.8)), SideGreeks("X25PE", **BASE_PE))
        f = compute_features(a, b)
        self.assertIsNone(f.ce_delta_chg)
        self.assertIsNone(f.total_oi_pct)
        self.assertEqual(f.pe_delta_chg, 0.0)


class ParticipationTest(unittest.TestCase):
    def test_bullish_participation_high_on_markup(self):
        f = feats(ce=dict(delta=0.65, gamma=0.012, iv=22.0, oi=112000), pe=dict(delta=-0.35, oi=100000), spot1=1012)
        gps_bull = participation_score(f, "bullish")
        gps_bear = participation_score(f, "bearish")
        self.assertGreater(gps_bull, 60.0)
        self.assertLess(gps_bear, gps_bull)

    def test_iv_up_without_oi_is_repricing(self):
        f = feats(ce=dict(iv=24.0, oi=99000), pe=dict(iv=24.0, oi=99000))
        from app.greeks_regime import participation_components
        self.assertLessEqual(participation_components(f, "bullish")["oi_iv"], -0.5)

    def test_neutral_direction_is_none(self):
        self.assertIsNone(participation_score(feats(), "neutral"))

    def test_adjust_confidence(self):
        self.assertEqual(adjust_confidence(70, 50), 70.0)
        self.assertEqual(adjust_confidence(70, 100), 84.0)   # +20%
        self.assertEqual(adjust_confidence(70, 0), 56.0)     # -20%
        self.assertEqual(adjust_confidence(95, 100), 100.0)  # clipped
        self.assertEqual(adjust_confidence(70, None), 70.0)
        self.assertIsNone(adjust_confidence(None, 80))


class TrackerTest(unittest.TestCase):
    def test_needs_min_span_then_uses_oldest_in_lookback(self):
        t = GreeksRegimeTracker(lookback_ms=300_000, min_span_ms=30_000)
        self.assertIsNone(t.update(snap(0, 1000.0, BASE_CE, BASE_PE)))
        self.assertIsNone(t.update(snap(10_000, 1000.0, BASE_CE, BASE_PE)))
        res = t.update(snap(60_000, 985.0, dict(BASE_CE, delta=0.30, oi=90000),
                            dict(BASE_PE, delta=-0.70, gamma=0.014, oi=115000)))
        self.assertIsNotNone(res)
        self.assertEqual(res.regime, "MARKDOWN")

    def test_old_snapshots_expire(self):
        t = GreeksRegimeTracker(lookback_ms=60_000, min_span_ms=30_000)
        t.update(snap(0, 1000.0, BASE_CE, BASE_PE))
        self.assertIsNone(t.update(snap(200_000, 1000.0, BASE_CE, BASE_PE)))


class CalibrationTest(unittest.TestCase):
    """2026-12-04 recalibration: calm is not accumulation; realistic moves classify."""

    def test_nothing_changed_is_neutral_not_accumulation(self):
        r = classify(feats())
        self.assertEqual(r.regime, "NEUTRAL")          # used to be ACCUMULATION by default
        self.assertNotIn("ACCUMULATION", r.reason)

    def test_iv_drop_gamma_rise_is_not_accumulation(self):
        # IV -1.5% lifts ATM gamma mechanically: repricing, not building.
        r = classify(feats(ce=dict(gamma=0.0103, iv=19.7), pe=dict(gamma=0.0103, iv=19.7)))
        self.assertNotEqual(r.regime, "ACCUMULATION")

    def test_oi_build_with_flat_price_is_accumulation(self):
        r = classify(feats(ce=dict(oi=103000), pe=dict(oi=103000)))
        self.assertEqual(r.regime, "ACCUMULATION")

    def test_realistic_5min_rally_is_markup(self):
        r = classify(feats(ce=dict(delta=0.52, iv=20.2, oi=101500), pe=dict(delta=-0.48, iv=20.2, oi=99000),
                           spot1=1002.5))   # +0.25% in 5 min, call delta +0.02
        self.assertEqual(r.regime, "MARKUP")
        self.assertGreater(r.gps_bullish, 60.0)
        self.assertLess(r.gps_bearish, 50.0)

    def test_realistic_5min_selloff_is_markdown(self):
        r = classify(feats(ce=dict(delta=0.48, oi=99000), pe=dict(delta=-0.52, gamma=0.0103, oi=102000),
                           spot1=997.5))
        self.assertEqual(r.regime, "MARKDOWN")


if __name__ == "__main__":
    unittest.main()
