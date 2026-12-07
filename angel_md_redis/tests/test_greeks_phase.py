"""Greeks Analyzer phase rules: Markup must fire without gamma>=0.02.

Spec §7.4 Markup requires delta band AND gamma increasing AND IV rising AND
breakout; these trending fixtures therefore ramp gamma/IV and pass
breakout=True (QA fix: no delta-only shortcut, None breakout != breakout).
"""

from __future__ import annotations

import unittest

from app.greeks_phase import GreeksPhaseTracker


def _tick(tracker: GreeksPhaseTracker, delta: float, **kwargs):
    kwargs.setdefault("cp", "CE")
    kwargs.setdefault("gamma", 0.011)
    kwargs.setdefault("theta", -1.8)
    kwargs.setdefault("vega", 0.12)
    kwargs.setdefault("iv", 0.22)
    kwargs.setdefault("price_change_pct", 0.04)
    return tracker.analyze(delta=delta, **kwargs)


class NoDataTest(unittest.TestCase):
    def test_missing_greeks_are_no_data_not_accumulation(self):
        t = GreeksPhaseTracker()
        res = t.analyze(
            cp="CE", delta=None, gamma=None, theta=None, vega=None, iv=None,
            price_change_pct=0.01,
        )
        self.assertEqual(res.phase, "NO_DATA")
        self.assertEqual(res.action, "HOLD")
        self.assertIn("missing_greeks", res.reason)


class AccumulationGuardTest(unittest.TestCase):
    def test_atm_band_low_gamma_is_not_accumulation(self):
        t = GreeksPhaseTracker()
        first = _tick(t, 0.55)
        second = _tick(t, 0.55)
        self.assertNotEqual(first.phase, "ACCUMULATION")
        self.assertNotEqual(second.phase, "ACCUMULATION")

    def test_quiet_otm_is_accumulation(self):
        t = GreeksPhaseTracker()
        _tick(t, 0.40)
        res = _tick(t, 0.40)
        self.assertEqual(res.phase, "ACCUMULATION")
        self.assertEqual(res.action, "NO_TRADE")


# Legs reach the gamma (+10%) / IV (+5%) window thresholds only on tick 3.
_RAMP = [dict(gamma=0.011, iv=20.0), dict(gamma=0.0115, iv=20.5), dict(gamma=0.0122, iv=21.1)]


def _trend(tracker, deltas, cp="CE"):
    last = None
    for d, kw in zip(deltas, _RAMP):
        last = _tick(tracker, d, cp=cp, breakout=True, **kw)
    return last


class MarkupFromDeltaTrendTest(unittest.TestCase):
    def test_rising_call_delta_enters_markup(self):
        t = GreeksPhaseTracker()
        last = _trend(t, (0.50, 0.54, 0.58))
        self.assertEqual(last.phase, "MARKUP")
        self.assertEqual(last.action, "BUY CALL")
        self.assertIn("delta_rising", last.reason)

    def test_rising_put_delta_magnitude_buys_put(self):
        t = GreeksPhaseTracker()
        last = _trend(t, (-0.50, -0.54, -0.58), cp="PE")
        self.assertEqual(last.phase, "MARKUP")
        self.assertEqual(last.action, "BUY PUT")

    def test_markup_holds_then_exits_on_delta_drop(self):
        t = GreeksPhaseTracker()
        _trend(t, (0.50, 0.54, 0.58))
        hold = _tick(t, 0.58, gamma=0.0122, iv=21.1)
        self.assertEqual(hold.phase, "MARKUP")
        self.assertEqual(hold.action, "HOLD")
        exit_res = _tick(t, 0.52, gamma=0.0122, iv=21.1)
        self.assertEqual(exit_res.phase, "DISTRIBUTION")
        self.assertEqual(exit_res.action, "EXIT")


if __name__ == "__main__":
    unittest.main()


class TimeWindowTrendTest(unittest.TestCase):
    """15-minute windowed gamma/IV trend (ts_ms given) makes MARKUP reachable."""

    def _run(self, gammas, ivs, step_sec=60, breakout=True, delta=0.6):
        t = GreeksPhaseTracker()
        res = None
        self.actions = []
        for i, (g, iv) in enumerate(zip(gammas, ivs)):
            res = t.analyze(cp="CE", delta=delta, gamma=g, theta=-1.8, vega=0.12,
                            iv=iv, price_change_pct=0.04, breakout=breakout,
                            ts_ms=1_000_000 + i * step_sec * 1000)
            self.actions.append(res.action)
        return res

    def test_slow_rise_over_window_is_markup(self):
        # +1% per minute: never 10% tick-to-tick, but +4% gamma / +4% IV in 4 min.
        gammas = [0.0100, 0.0101, 0.0102, 0.0103, 0.0104]
        ivs = [0.200, 0.202, 0.204, 0.206, 0.208]
        res = self._run(gammas, ivs)
        # Fires once (+3% at minute 3), then stays in MARKUP as HOLD.
        self.assertEqual(self.actions.count("BUY CALL"), 1)
        self.assertEqual(self.actions[3], "BUY CALL")
        self.assertEqual(res.phase, "MARKUP")
        self.assertAlmostEqual(res.gamma_window_pct, 4.0, places=2)
        self.assertAlmostEqual(res.iv_window_pct, 4.0, places=2)

    def test_small_rise_below_threshold_is_not_markup(self):
        gammas = [0.0100, 0.01005, 0.0101, 0.01015, 0.0102]   # +2% < 2.5%
        ivs = [0.200, 0.202, 0.204, 0.206, 0.208]
        self.assertNotEqual(self._run(gammas, ivs).phase, "MARKUP")

    def test_iv_flat_is_not_markup(self):
        gammas = [0.0100, 0.0101, 0.0102, 0.0103, 0.0104]
        ivs = [0.200] * 5
        self.assertNotEqual(self._run(gammas, ivs).phase, "MARKUP")

    def test_no_breakout_is_not_markup(self):
        gammas = [0.0100, 0.0101, 0.0102, 0.0103, 0.0104]
        ivs = [0.200, 0.202, 0.204, 0.206, 0.208]
        self.assertNotEqual(self._run(gammas, ivs, breakout=False).phase, "MARKUP")

    def test_old_readings_drop_out_of_window(self):
        # Rise in the first minutes, then flat for 20 minutes: by the end the
        # window only holds the flat readings, so the rise no longer counts.
        gammas = [0.0100, 0.0104] + [0.0104] * 21
        ivs = [0.200, 0.208] + [0.208] * 21
        res = self._run(gammas, ivs, breakout=False)   # 1-minute steps
        self.assertAlmostEqual(res.gamma_window_pct, 0.0, places=4)
        self.assertAlmostEqual(res.iv_window_pct, 0.0, places=4)

    def test_needs_minimum_samples(self):
        res = self._run([0.0100, 0.0104], [0.200, 0.208])
        self.assertIsNone(res.gamma_window_pct)
        self.assertNotEqual(res.phase, "MARKUP")


class SteadyExitTest(unittest.TestCase):
    """With ts_ms the MARKUP exit needs a real slide (held 60s) or a one-tick collapse."""

    RISE_G = [0.0100, 0.0101, 0.0102, 0.0103]
    RISE_I = [0.200, 0.202, 0.204, 0.206]

    def setUp(self):
        self.t = GreeksPhaseTracker()
        self.ts = 0
        for g, iv in zip(self.RISE_G, self.RISE_I):
            res = self._tick(g, iv)
        self.assertEqual(res.action, "BUY CALL")

    def _tick(self, gamma, iv, delta=0.6, step_sec=60, theta=-1.8):
        self.ts += step_sec * 1000
        return self.t.analyze(cp="CE", delta=delta, gamma=gamma, theta=theta, vega=0.12, iv=iv,
                              price_change_pct=0.04, breakout=True, ts_ms=self.ts)

    def test_small_wiggle_holds(self):
        res = self._tick(0.01025, 0.2050)    # -0.5% gamma, -0.5% iv
        self.assertEqual((res.phase, res.action), ("MARKUP", "HOLD"))

    def test_tiny_delta_dip_no_longer_exits(self):
        res = self._tick(0.0103, 0.206, delta=0.597)
        self.assertEqual(res.phase, "MARKUP")

    def test_single_spike_tick_does_not_exit(self):
        self.assertEqual(self._tick(0.0103, 0.200, step_sec=10).phase, "MARKUP")   # -2.9% IV, first seen
        self.assertEqual(self._tick(0.0103, 0.206, step_sec=10).phase, "MARKUP")   # back up: slide reset
        self.assertEqual(self._tick(0.0103, 0.200, step_sec=50).phase, "MARKUP")   # new slide, 50s < 60s

    def test_slide_held_60s_exits(self):
        self._tick(0.0103, 0.200, step_sec=10)
        res = self._tick(0.0103, 0.200, step_sec=60)
        self.assertEqual((res.phase, res.action), ("DISTRIBUTION", "EXIT"))
        self.assertIn("iv_dropping_sharply", res.reason)

    def test_one_tick_collapse_exits_at_once(self):
        res = self._tick(0.0080, 0.206, step_sec=5)     # gamma -22% in one tick
        self.assertEqual(res.action, "EXIT")
        self.assertIn("gamma_falling", res.reason)

    def test_markup_expires_without_reconfirmation(self):
        # Flat readings: the rise stays "confirmed" while it is inside the 15-min
        # window, then 30 more minutes without re-confirmation -> expiry.
        phases = [self._tick(0.0103, 0.206) for _ in range(60)]
        first_neutral = next(i for i, r in enumerate(phases) if r.phase != "MARKUP")
        self.assertIn("markup_expired", phases[first_neutral].reason)
        self.assertTrue(30 < first_neutral + 1 <= 46, first_neutral)


if __name__ == "__main__":
    unittest.main()
