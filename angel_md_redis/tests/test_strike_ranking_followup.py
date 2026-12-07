"""Strike Ranking brief follow-ups: OI-trend bonus, SIE score + structuring gates, exit spot in the journal."""

from __future__ import annotations

import json
import unittest
from dataclasses import replace

import run_strike_intel as rsi
import run_trade_journal as rtj
from app.strike_intel import SIEConfig, oi_trend_adjustment, rank_strikes
from app.trade_journal import learning_outcome_row, move_fields
from tests.test_liquidity_scale_out import KEY, position
from tests.test_order_executor_runner import T0, FakeRedis
from tests.test_strike_intel import _cand, _chain, _ctx

SHADOW = SIEConfig()                                          # defaults: both gates shadow, min 90
ENFORCE = SIEConfig(score_gate_mode="enforce", struct_mode="enforce")
OFF = SIEConfig(score_gate_mode="off", struct_mode="off")
GOOD_EM = dict(em_confidence=80.0, em_move_signed=0.009)      # +0.9 %, bullish, confident


class OITrendTest(unittest.TestCase):
    def test_adjustment(self):
        self.assertEqual(oi_trend_adjustment("LONG_BUILDUP"), 5.0)
        self.assertEqual(oi_trend_adjustment("short_buildup"), -5.0)
        for b in ("SHORT_COVERING", "LONG_UNWINDING", "NEUTRAL", "", None):
            self.assertEqual(oi_trend_adjustment(b), 0.0, b)

    def test_bonus_moves_the_ranking(self):
        ctx = _ctx(**GOOD_EM)
        plain = rank_strikes(_chain(), ctx, OFF)
        second = plain.top[1]
        boosted = [replace(c, oi_buildup="LONG_BUILDUP") if c.tradingsymbol == second.tradingsymbol else c
                   for c in _chain()]
        res = rank_strikes(boosted, ctx, OFF)
        b = next(x for x in res.ranked if x.tradingsymbol == second.tradingsymbol)
        self.assertAlmostEqual(b.strike_score, min(second.strike_score + 5.0, 100.0), places=3)
        self.assertEqual((b.oi_buildup, b.oi_trend_adj), ("LONG_BUILDUP", 5.0))
        self.assertTrue(any("OI long buildup" in x for x in b.reasons))


class GateTest(unittest.TestCase):
    def test_off_changes_nothing(self):
        res = rank_strikes(_chain(), _ctx(), OFF)
        self.assertEqual((res.status, res.gate_reasons, res.gate_shadow), ("OK", [], []))

    def test_shadow_records_but_never_blocks(self):
        res = rank_strikes(_chain(), _ctx(), SHADOW)            # no EM confidence -> fail closed (shadow)
        self.assertEqual(res.status, "OK")
        self.assertEqual(res.gate_reasons, [])
        self.assertIn("structuring:MISSING_CONFIDENCE", res.gate_shadow)
        if res.best.strike_score < 90:
            self.assertIn("score_below_90", res.gate_shadow)

    def test_enforce_score_gate(self):
        hi = SIEConfig(score_gate_mode="enforce", struct_mode="off", min_top_score=101.0)
        res = rank_strikes(_chain(), _ctx(), hi)
        self.assertEqual((res.status, res.reason), ("SKIP", "gate:score_below_101"))
        self.assertTrue(res.top)                                # ranking kept for the dashboard
        lo = replace(hi, min_top_score=1.0)
        self.assertEqual(rank_strikes(_chain(), _ctx(), lo).status, "OK")

    def test_enforce_structuring_picks_in_band_strike(self):
        res = rank_strikes(_chain(), _ctx(**GOOD_EM), replace(ENFORCE, min_top_score=0.0))
        self.assertEqual(res.status, "OK", res.reason)
        self.assertTrue(0.5 <= abs(res.best.delta) <= 0.7, res.best.delta)
        for x in res.ranked:
            if not 0.5 <= abs(x.delta) <= 0.7:
                self.assertIn("delta_out_of_band", x.reject_reasons)

    def test_enforce_structuring_trade_level_rejects(self):
        cfg = replace(ENFORCE, min_top_score=0.0)
        for over, code in ((dict(em_confidence=40.0, em_move_signed=0.009), "structuring:LOW_CONFIDENCE"),
                           (dict(em_confidence=80.0, em_move_signed=-0.009), "structuring:DIRECTION_MISMATCH"),
                           (dict(em_confidence=80.0, em_move_signed=0.002, em_pct=0.2),
                            "structuring:SMALL_EXPECTED_MOVE")):
            res = rank_strikes(_chain(), _ctx(**over), cfg)
            self.assertEqual(res.status, "SKIP", over)
            self.assertIn(code, res.gate_reasons, over)


class RunnerTest(unittest.TestCase):
    def test_oi_buildup_fresh_only(self):
        r = FakeRedis()
        r.set("md:oi:latest:X", json.dumps({"ts_ms": str(T0), "buildup_type": "long_buildup"}))
        self.assertEqual(rsi.oi_buildup(r, "X", T0 + 1000), "LONG_BUILDUP")
        self.assertEqual(rsi.oi_buildup(r, "X", T0 + 3_600_000), "")
        self.assertEqual(rsi.oi_buildup(r, "MISSING", T0), "")

    def test_em_confidence_prefers_adjusted(self):
        self.assertEqual(rsi.em_confidence({"confidence": "70", "confidence_adjusted": "55"}), 55.0)
        self.assertEqual(rsi.em_confidence({"confidence": "70"}), 70.0)
        self.assertIsNone(rsi.em_confidence({}))

    def test_payload_carries_gates(self):
        res = rank_strikes(_chain(), _ctx(), SHADOW)
        p = rsi.build_payload(res, {}, "2026-10-09", T0, {})
        self.assertEqual(json.loads(p["gate_reasons"]), [])
        self.assertIn("structuring:MISSING_CONFIDENCE", json.loads(p["gate_shadow"]))
        self.assertIn("oi_adj", json.loads(p["ranked"])[0])
        self.assertIn("oi_trend_adj", json.loads(p["top"])[0])

    def test_defaults_are_shadow(self):
        cfg = rsi.sie_config()
        self.assertEqual((cfg.score_gate_mode, cfg.struct_mode, cfg.min_top_score), ("shadow", "shadow", 90.0))


class MoveFieldsTest(unittest.TestCase):
    def test_ce_and_pe(self):
        ce = move_fields(25000.0, 25100.0, "CE", 200.0)
        self.assertEqual((ce["actual_move_pts"], ce["actual_move_pct"], ce["favorable_move_pts"], ce["em_capture"]),
                         (100.0, 0.4, 100.0, 0.5))
        pe = move_fields(25000.0, 25100.0, "PE", 200.0)
        self.assertEqual((pe["favorable_move_pts"], pe["em_capture"]), (-100.0, -0.5))

    def test_missing(self):
        self.assertIsNone(move_fields(None, 25100.0, "CE", 200.0)["actual_move_pct"])
        self.assertIsNone(move_fields(25000.0, None, "CE", 200.0)["exit_spot"])
        self.assertIsNone(move_fields(25000.0, 25100.0, "CE", None)["em_capture"])

    def test_journal_record_and_learning_row(self):
        r = FakeRedis()
        pos = replace(position(2), context=dict(position(2).context, expected_move="200"))
        r.set(KEY, json.dumps(pos.to_dict()))
        r.set("md:bidask:latest:NIFTY", json.dumps({"ts_ms": str(T0), "mid": "25100", "ltp": "25099"}))
        rtj._close(r, KEY, pos, 110.0, T0, "TIME", {}, 10.0, 10.0, "shadow")
        rec = r.streams["md:journal"][0]
        self.assertEqual((rec["exit_spot"], rec["actual_move_pct"], rec["em_capture"]), ("25100.0", "0.4", "0.5"))
        row = r.streams["md:journal:outcome"][0]
        self.assertEqual((row["actual_move_pct"], row["em_capture"]), ("0.4", "0.5"))
        self.assertEqual(learning_outcome_row({})["exit_spot"], "")

    def test_stale_underlying_quote_leaves_blank(self):
        r = FakeRedis()
        r.set("md:bidask:latest:NIFTY", json.dumps({"ts_ms": str(T0 - 3_600_000), "mid": "25100"}))
        self.assertIsNone(rtj.exit_spot(r, "NIFTY", T0))


if __name__ == "__main__":
    unittest.main()
