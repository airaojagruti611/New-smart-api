"""Greeks Regime brief follow-ups: GPS-adjusted confidence on the trade path, exit readiness vote,
regime recorded at entry."""

from __future__ import annotations

import json
import unittest
from dataclasses import replace
from unittest import mock

import run_probability
import run_strike_intel as rsi
import run_trade_journal as rtj
from app.exit_decision import ExitPolicy, exhaustion
from app.trade_journal import learning_outcome_row, open_position
from tests.test_exit_decision import inp, pos, st_for
from tests.test_order_executor_runner import T0, FakeRedis
from tests.test_strike_intel import _chain, _ctx
from tests.test_trade_journal import APPROVAL
from app.strike_intel import rank_strikes

P = ExitPolicy()


class GpsConfidenceTest(unittest.TestCase):
    EM = {"confidence": "70", "confidence_adjusted": "80.5", "greeks_participation_score": "75",
          "greeks_regime": "MARKUP"}

    def test_sie_payload_uses_adjusted(self):
        res = rank_strikes(_chain(), _ctx())
        p = rsi.build_payload(res, {}, "2026-10-09", T0, self.EM)
        self.assertEqual((p["em_confidence"], p["em_confidence_raw"]), ("80.5", "70"))
        self.assertEqual((p["greeks_participation_score"], p["greeks_regime"]), ("75", "MARKUP"))

    def test_disabled_or_missing_falls_back_to_raw(self):
        self.assertEqual(rsi.em_confidence(self.EM, use_gps=False), 70.0)
        self.assertEqual(rsi.em_confidence({"confidence": "70", "confidence_adjusted": "None"}, use_gps=True), 70.0)

    def test_reentry_path_uses_adjusted(self):
        out = run_probability.live_sie_fields({}, htf={}, st={}, ema={}, volume={}, oi_und={}, em=self.EM,
                                              liq={}, bidask={})
        self.assertEqual(out["em_confidence"], "80.5")
        with mock.patch.dict("os.environ", {"SIE_USE_GPS_CONFIDENCE": "0"}):
            out = run_probability.live_sie_fields({}, htf={}, st={}, ema={}, volume={}, oi_und={}, em=self.EM,
                                                  liq={}, bidask={})
        self.assertEqual(out["em_confidence"], "70")
        out = run_probability.live_sie_fields({}, htf={}, st={}, ema={}, volume={}, oi_und={},
                                              em={"confidence": "70"}, liq={}, bidask={})
        self.assertEqual(out["em_confidence"], "70")


class ExitReadinessTest(unittest.TestCase):
    def vote(self, side, **kw):
        p = pos(side=side)
        s = exhaustion(p, st_for(p), inp(T0, bid=100.0, **kw), P, [], None)
        return "greeks_regime_adverse" in s.evidence, s.detail

    def test_ce_readiness_joins_regime_vote(self):
        self.assertTrue(self.vote("CE", greeks_exit_readiness=75.0)[0])
        hit, d = self.vote("CE", greeks_exit_readiness=60.0)
        self.assertFalse(hit)
        self.assertEqual((d["greeks_exit_readiness"], d["exit_readiness_vote"]), (60.0, False))

    def test_no_double_count_with_distribution(self):
        p = pos(side="CE")
        s = exhaustion(p, st_for(p), inp(T0, bid=100.0, greeks_regime="DISTRIBUTION", greeks_exit_readiness=90.0), P, [], None)
        self.assertEqual(sum(1 for e in s.evidence if e == "greeks_regime_adverse"), 1)

    def test_pe_and_disabled_ignore_readiness(self):
        self.assertFalse(self.vote("PE", greeks_exit_readiness=95.0)[0])
        p = pos(side="CE")
        s = exhaustion(p, st_for(p), inp(T0, bid=100.0, greeks_exit_readiness=95.0),
                       replace(P, greeks_exit_readiness=0.0), [], None)
        self.assertNotIn("greeks_regime_adverse", s.evidence)

    def test_policy_env(self):
        self.assertEqual(ExitPolicy.from_env({"EXIT_GREEKS_EXIT_READINESS": "80"}).greeks_exit_readiness, 80.0)


@mock.patch.object(rtj, "is_eod", return_value=False)
class EntryRegimeTest(unittest.TestCase):
    DOC = {"regime": "MARKUP", "gps_bullish": "72", "gps_bearish": "31", "breakout_readiness": "40",
           "exit_readiness": "12", "trend_strength": "66"}

    def test_shadow_open_records_regime(self, _eod):
        r = FakeRedis()
        r.set("md:greeks:regime:latest:TCS", json.dumps(dict(self.DOC, ts_ms=str(T0))))
        r.set("md:bidask:latest:TCS26OCT2100CE", json.dumps({"ts_ms": str(T0), "bid": "20", "ask": "20.2"}))
        rtj.handle_approval(r, dict(APPROVAL, status="APPROVED"), T0, mode="shadow")
        ctx = json.loads(r.get("md:position:open:TCS26OCT2100CE"))["context"]
        self.assertEqual((ctx["entry_greeks_regime"], ctx["entry_gps"], ctx["entry_exit_readiness"]),
                         ("MARKUP", "72", "12"))

    def test_pe_uses_bearish_gps_and_stale_is_blank(self, _eod):
        r = FakeRedis()
        r.set("md:greeks:regime:latest:TCS", json.dumps(dict(self.DOC, ts_ms=str(T0))))
        self.assertEqual(rtj.entry_greeks_context(r, "TCS", "PE", T0)["entry_gps"], "31")
        ctx = rtj.entry_greeks_context(r, "TCS", "CE", T0 + 3_600_000)
        self.assertEqual(set(ctx.values()), {""})

    def test_learning_row_carries_regime(self, _eod):
        p = open_position(APPROVAL, 20.2, now_ms=0)
        p = replace(p, context=dict(p.context, entry_greeks_regime="MARKUP", entry_gps="72"))
        from app.trade_journal import close_position
        row = learning_outcome_row(close_position(p, 22.0, 60_000, "TIME"))
        self.assertEqual((row["entry_greeks_regime"], row["entry_gps"]), ("MARKUP", "72"))


if __name__ == "__main__":
    unittest.main()
