"""Spec §18.3 / §18.4 (2026-12-07): one budget formula for ICARE and the Capital Allocation Engine;
allocation score from the Trade Ranking view (rank score, EV per risk net of costs, decision, correlation)."""

from __future__ import annotations

import json
import unittest
from dataclasses import replace

from app import icare
from app.capital_alloc import (
    Candidate, CapitalConfig, RankView, StrikeOption, allocate, allocation_score, deployable_budget,
    rank_view_from_doc,
)
from app.risk_management import deploy_budget

LOOSE = CapitalConfig(max_loss_pct=100.0, max_position_pct=100.0)
NOW = 1_800_000_000_000


def cand(sym, rank=None, score=80.0, conf=100.0):
    o = StrikeOption(strike=1.0, token=sym, tradingsymbol=sym, premium=100.0, lot_size=50)
    return Candidate(sym, "CE", score, conf, "TREND", None, (o,), rank=rank)


class SharedBudgetTest(unittest.TestCase):
    def test_brief_formula(self):
        self.assertEqual(deploy_budget(100_000, 100_000, 20, 80), (20_000, 80_000, 80_000))
        self.assertEqual(deploy_budget(100_000, 50_000, 20, 80), (20_000, 30_000, 30_000))
        self.assertEqual(deploy_budget(100_000, 100_000, 10, 80), (10_000, 90_000, 80_000))   # U_max binds
        self.assertEqual(deploy_budget(100_000, 15_000, 20, 80)[2], 0.0)                      # below reserve
        self.assertEqual(deploy_budget(None, 100_000, 20, 80), (20_000, 80_000, 80_000))

    def test_icare_and_allocator_agree(self):
        for total, avail, res, u in [(100_000, 100_000, 20, 80), (100_000, 60_000, 20, 80),
                                     (250_000, 180_000, 15, 70), (100_000, 10_000, 20, 80)]:
            cfg_i = replace(icare.ICAREConfig(), reserve_pct=res, u_max_pct=u)
            cfg_c = CapitalConfig(reserve_pct=res, u_max_pct=u)
            r_i, b_i = icare.deployable_budget(total, avail, cfg_i)
            r_c, _d, b_c = deployable_budget(avail, cfg_c, total_capital=total)
            self.assertEqual((r_i, b_i), (r_c, b_c), (total, avail, res, u))


class AllocationScoreTest(unittest.TestCase):
    def test_no_ranking_falls_back_to_strike_score(self):
        self.assertEqual(allocation_score(cand("A")), (80.0, "strike_select"))

    def test_take_trade_uses_rank_score_and_edge(self):
        self.assertEqual(allocation_score(cand("A", RankView(90.0, "TAKE_TRADE", 500.0, 0.8))), (90.0, "ranking"))
        s, _ = allocation_score(cand("A", RankView(90.0, "TAKE_TRADE", 100.0, 0.25)))   # edge 0.25 / 0.5
        self.assertAlmostEqual(s, 45.0)
        self.assertEqual(allocation_score(cand("A", RankView(90.0, "TAKE_TRADE", None, None)))[0], 90.0)

    def test_watch_correlated_reject_and_negative_ev(self):
        self.assertAlmostEqual(allocation_score(cand("A", RankView(80.0, "WATCH", 300.0, 1.0)))[0], 40.0)
        self.assertAlmostEqual(allocation_score(cand("A", RankView(80.0, "WATCH", 300.0, 1.0, correlated=True)))[0], 20.0)
        self.assertEqual(allocation_score(cand("A", RankView(80.0, "REJECT", 300.0, 1.0))), (0.0, "ranking_reject"))
        self.assertEqual(allocation_score(cand("A", RankView(80.0, "TAKE_TRADE", -5.0, -0.1))),
                         (0.0, "ranking_ev_not_positive"))

    def test_rejected_candidate_gets_nothing_and_others_share(self):
        out = allocate([cand("A", RankView(90.0, "TAKE_TRADE", 500.0, 1.0)),
                        cand("B", RankView(95.0, "REJECT", 500.0, 1.0))], 100_000, LOOSE)
        self.assertEqual((out[0].status, out[0].weight, out[0].score_source), ("OK", 1.0, "ranking"))
        self.assertEqual((out[1].status, out[1].reason, out[1].lots), ("SKIP", "ranking_reject", 0))

    def test_better_edge_gets_more(self):
        out = allocate([cand("A", RankView(80.0, "TAKE_TRADE", 500.0, 1.0)),
                        cand("B", RankView(80.0, "TAKE_TRADE", 50.0, 0.1))], 100_000, LOOSE)
        self.assertGreater(out[0].weight, out[1].weight)
        self.assertGreater(out[0].lots, out[1].lots)


class RankViewParseTest(unittest.TestCase):
    def doc(self, **kw):
        d = {"side": "CE", "rank_ts_ms": str(NOW - 10_000), "trade_score": "84.5", "rank_decision": "WATCH",
             "rank_expected_value": "320.0", "rank_ev_per_risk": "0.6",
             "rank_reject_reasons": json.dumps(["CORRELATED_SECTOR"])}
        d.update(kw)
        return d

    def test_parse_ranking_payload(self):
        self.assertEqual(rank_view_from_doc(self.doc(), "CE", NOW, 300_000),
                         RankView(84.5, "WATCH", 320.0, 0.6, correlated=True))

    def test_stale_other_side_missing(self):
        self.assertIsNone(rank_view_from_doc(self.doc(rank_ts_ms=str(NOW - 400_000)), "CE", NOW, 300_000))
        self.assertIsNone(rank_view_from_doc(self.doc(), "PE", NOW, 300_000))
        self.assertIsNone(rank_view_from_doc(None, "CE", NOW, 300_000))

    def test_ranking_payload_key_names(self):
        """The keys rank_view_from_doc reads are the ones run_trade_ranking.build_payload writes."""
        import run_trade_ranking as rtr
        from app.trade_ranking import RankResult
        res = RankResult(**{k: _dummy(k) for k in RankResult.__dataclass_fields__})
        p = rtr.build_payload(res, {"symbol": "A", "side": "CE"}, NOW, False, [])
        for k in ("trade_score", "rank_decision", "rank_expected_value", "rank_ev_per_risk",
                  "rank_reject_reasons", "rank_ts_ms", "side"):
            self.assertIn(k, p)
        self.assertEqual(rank_view_from_doc(p, "CE", NOW, 300_000), RankView(70.0, "TAKE_TRADE", 250.0, 0.5))


def _dummy(k):
    return {"trade_score": 70.0, "decision": "TAKE_TRADE", "expected_value": 250.0, "ev_per_risk": 0.5,
            "symbol": "A", "option": "A CE", "side": "CE", "direction": "CALL", "candidate_id": "x",
            "status": "SCORED", "confidence": "TAKE", "components": {}, "votes": {}, "gates": {},
            "missing": [], "reasons": [], "warnings": [], "reject_reasons": [], "flags": [],
            "conflict_factor": 1.0, "risk_factor": 1.0, "dq": 1.0, "ev_source": "model",
            "feasible_lots": 1, "tsl_rule": ""}.get(k)


if __name__ == "__main__":
    unittest.main()
