"""ICARE tries SIE's #2 / #3 strike when #1 fails only for strike-specific reasons."""

from __future__ import annotations

import json
import unittest

import run_icare
from tests.test_fix_decision_runners import MAX, NOW, FakeRedis, prob_msg, sid


def _row(rank, tsym, strike, premium, gain=6.0, status="OK"):
    return {"rank": rank, "tradingsymbol": tsym, "token": str(strike), "strike": strike, "status": status,
            "strike_score": 80.0 - rank, "greeks_score": 75.0, "execution_quality": 90.0, "premium": premium,
            "delta": 0.55, "gamma": 0.01, "theta_per_day": -1.0, "vega_per_point": 1.0, "iv": 0.2,
            "liquidity_score": 90.0, "liquidity_band": "GREEN", "spread_pct": 0.4, "lot_size": 175.0,
            "bucket_key": f"B{rank}", "bucket_key_ext": f"E{rank}",
            "projection": {"premium": premium + gain, "premium_gain": gain, "premium_gain_iv_down": gain - 1,
                           "delta": 0.6, "premium_change_adverse": -0.4 * gain}}


# #1 is far too expensive for the account (zero lots), #2 is affordable.
TOP = [_row(1, "TCS26OCT2000CE", 2000, 4000.0, gain=1200.0), _row(2, "TCS26OCT2100CE", 2100, 20.0),
       _row(3, "TCS26OCT2200CE", 2200, 12.0)]


def _msg(top=TOP, **over):
    first = top[0]
    return prob_msg(tradingsymbol=first["tradingsymbol"], strike=str(first["strike"]),
                    premium=str(first["premium"]), projected_premium_gain=str(first["projection"]["premium_gain"]),
                    projected_premium_change_adverse=str(first["projection"]["premium_change_adverse"]),
                    top=json.dumps(top), **over)


class FallbackTest(unittest.TestCase):
    def setUp(self):
        self.r = FakeRedis()

    def _handle(self, fields):
        return run_icare.handle_message(self.r, "md:probability", sid(NOW - 1000), fields, {"TCS"},
                                        {"TCS": "IT"}, NOW, max_signal_age_ms=MAX)

    def test_unaffordable_first_strike_falls_back_to_second(self):
        p = self._handle(_msg())
        self.assertEqual(p["status"], "APPROVED", p["reasons"])
        self.assertEqual(p["tradingsymbol"], "TCS26OCT2100CE")
        self.assertEqual(p["strike_rank"], "2")
        self.assertEqual(p["fallback_from"], "TCS26OCT2000CE")
        tried = json.loads(p["fallback_tried"])
        self.assertEqual(tried[0]["tradingsymbol"], "TCS26OCT2000CE")
        self.assertTrue(run_icare.fallback_retryable(tried[0]["reasons"]), tried)
        self.assertIn("zero_lots_by_margin", tried[0]["reasons"])
        self.assertIn("STRIKE_FALLBACK", json.loads(p["flags"]))
        self.assertEqual(p["bucket_key"], "B2")            # learning label follows the strike taken
        origin = json.loads(self.r.get(f"{run_icare.ORIGIN_PREFIX}TCS26OCT2100CE"))
        self.assertEqual(origin["tradingsymbol"], "TCS26OCT2100CE")

    def test_first_strike_approved_no_fallback(self):
        top = [TOP[1], TOP[2]]
        p = self._handle(_msg(top=top))
        self.assertEqual(p["status"], "APPROVED")
        self.assertEqual(p["strike_rank"], "1")
        self.assertNotIn("fallback_tried", p)

    def test_setup_level_reject_never_retries(self):
        self.r.set("md:control:kill_switch", "1")
        p = self._handle(_msg())
        self.assertEqual(p["status"], "REJECTED")
        self.assertEqual(p["tradingsymbol"], "TCS26OCT2000CE")
        self.assertNotIn("fallback_tried", p)

    def test_probability_reject_never_retries(self):
        p = self._handle(_msg(decision="REJECT"))
        self.assertEqual(p["status"], "REJECTED")
        self.assertNotIn("fallback_tried", p)

    def test_all_strikes_too_expensive_reports_all_tries(self):
        top = [_row(1, "A1", 2000, 4000.0, 1200.0), _row(2, "A2", 2100, 3900.0, 1200.0),
               _row(3, "A3", 2200, 3800.0, 1200.0)]
        p = self._handle(_msg(top=top))
        self.assertEqual(p["status"], "REJECTED")
        self.assertEqual([t["tradingsymbol"] for t in json.loads(p["fallback_tried"])], ["A1", "A2"])
        self.assertEqual(p["tradingsymbol"], "A3")

    def test_rejected_sie_rows_and_reentries_skipped(self):
        top = [TOP[0], _row(2, "BAD", 2100, 20.0, status="REJECTED"), TOP[2]]
        alts = run_icare.strike_alternatives(_msg(top=top))
        self.assertEqual([a["tradingsymbol"] for a in alts], ["TCS26OCT2200CE"])
        self.assertEqual(run_icare.strike_alternatives(_msg(reentry="1")), [])

    def test_disabled_switch(self):
        orig = run_icare.STRIKE_FALLBACK
        run_icare.STRIKE_FALLBACK = False
        try:
            p = self._handle(_msg())
        finally:
            run_icare.STRIKE_FALLBACK = orig
        self.assertEqual(p["status"], "REJECTED")
        self.assertNotIn("fallback_tried", p)

    def test_retryable_classifier(self):
        self.assertTrue(run_icare.fallback_retryable(["zero_lots_by_risk", "expected_value_not_positive"]))
        self.assertFalse(run_icare.fallback_retryable(["zero_lots_by_risk", "kill_switch_active"]))
        self.assertFalse(run_icare.fallback_retryable([]))


if __name__ == "__main__":
    unittest.main()
