"""Strike Price Selector brief follow-ups: per-trade holding time, ATM +/-10 window."""

from __future__ import annotations

import datetime as dt
import unittest
from unittest import mock

import run_strike_intel as rsi
from app.option_pricing import IST
from app.strike_intel import plan_hold_minutes, rank_strikes, select_window
from tests.test_strike_intel import _cand, _ctx

PHASES = {"STRONG_TREND": 90.0, "NORMAL_TREND": 60.0, "HIGH_VOLATILITY": 30.0, "EXPIRY_DAY": 30.0}


def ist(hh, mm):
    return dt.datetime(2026, 12, 8, hh, mm, tzinfo=IST)


class PlanHoldTest(unittest.TestCase):
    def test_phase_value_and_eod_cap(self):
        self.assertEqual(plan_hold_minutes("STRONG_TREND", PHASES, 60.0, 300.0), 90.0)
        self.assertEqual(plan_hold_minutes("HIGH_VOLATILITY", PHASES, 60.0, 300.0), 30.0)
        self.assertEqual(plan_hold_minutes("STRONG_TREND", PHASES, 60.0, 25.0), 25.0)   # 14:55 entry
        self.assertEqual(plan_hold_minutes("NORMAL_TREND", PHASES, 60.0, 2.0), 5.0)     # floor
        self.assertEqual(plan_hold_minutes("NORMAL_TREND", PHASES, 60.0, -10.0), 5.0)
        self.assertEqual(plan_hold_minutes("UNKNOWN", {}, 60.0, None), 60.0)

    def test_minutes_to_eod(self):
        self.assertEqual(rsi.minutes_to_eod(ist(14, 50), "15:20"), 30.0)
        self.assertEqual(rsi.minutes_to_eod(ist(10, 0), "15:20"), 320.0)

    def test_runner_defaults_keep_60_until_eod(self):
        self.assertEqual(set(rsi.HOLD_BY_PHASE.values()), {rsi.HOLD_MINUTES})
        self.assertEqual(rsi.with_planned_hold(_ctx(), ist(10, 0)).hold_minutes, 60.0)
        self.assertEqual(rsi.with_planned_hold(_ctx(), ist(14, 50)).hold_minutes, 30.0)

    def test_phase_overrides(self):
        with mock.patch.object(rsi, "HOLD_BY_PHASE", PHASES):
            strong = _ctx(em_direction="STRONG_BULLISH", trend_aligned=True)
            self.assertEqual(rsi.with_planned_hold(strong, ist(10, 0)).hold_minutes, 90.0)

    def test_shorter_hold_lowers_theta_risk_and_reaches_payload(self):
        chain = [_cand(k) for k in range(24300, 24900, 100)]
        long_ = rank_strikes(chain, _ctx(hold_minutes=180.0))
        short = rank_strikes(chain, _ctx(hold_minutes=5.0))
        a = next(x for x in long_.ranked if x.strike == 24500.0)
        b = next(x for x in short.ranked if x.strike == 24500.0)
        self.assertLess(b.theta_risk_pct, a.theta_risk_pct)
        p = rsi.build_payload(short, {}, "2026-10-09", 1, {})
        self.assertEqual(p["hold_minutes"], "5.0")


class WindowTest(unittest.TestCase):
    def test_plus_minus_ten(self):
        chain = [_cand(k) for k in range(23000, 26050, 50)]
        w = select_window(chain, "CE", 24510.0, 10)
        self.assertEqual(len(w), 21)
        self.assertEqual((w[0].strike, w[-1].strike), (24000.0, 25000.0))


if __name__ == "__main__":
    unittest.main()
