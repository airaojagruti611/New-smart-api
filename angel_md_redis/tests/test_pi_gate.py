"""Portfolio Intelligence entry gate: recommender / vol regime enforced in ICARE, min_score in Trade Ranking."""

from __future__ import annotations

import json
import os
import unittest
from unittest import mock

import run_icare
import run_trade_ranking as rtr
from app.icare import evaluate
from app.portfolio_intel import recommender as R
from app.portfolio_intel.config import IntelConfig
from app.portfolio_intel.gate import PIGateConfig, evaluate_gate, gate_verdict, regime_min_score
from tests.test_fix_decision_runners import NOW, FakeRedis, prob_msg, sid
from tests.test_icare import CFG, _inp, _pf

ENFORCE = PIGateConfig()
TSYM = "TCS26OCT2100CE"


def intel(decision="APPROVE", reasons=(), gate=True, candidates=(), age_ms=1000):
    d = {"ts_ms": NOW - age_ms, "decision": decision, "reasons": list(reasons), "candidates": list(candidates)}
    if gate:
        d.update(gate_decision=decision, gate_reasons=list(reasons))
    return d


def vol(regime="NORMAL", rm=1.0, allow=True, min_score=60.0, age_ms=1000):
    return {"ts_ms": NOW - age_ms, "regime": regime, "risk_multiplier": rm, "allow_new_entries": allow,
            "min_score": min_score}


def gate(i=None, v=None, cfg=ENFORCE, symbol="TCS", side="CE", tsym=TSYM):
    return evaluate_gate(i, v, symbol, side, tsym, NOW, cfg)


class GateDecisionTest(unittest.TestCase):
    def test_approve_fresh_allows(self):
        g = gate(intel(), vol())
        self.assertEqual((g.action, g.block_reasons, g.checked, g.flags), ("ALLOW", [], True, []))

    def test_reject_blocks_with_reason_codes(self):
        g = gate(intel("REJECT", ["CIRCUIT_BREAKER_TRIPPED"]), vol())
        self.assertEqual(g.action, "BLOCK")
        self.assertEqual(g.block_reasons, ["portfolio_intel_reject", "pi:CIRCUIT_BREAKER_TRIPPED"])

    def test_allow_new_entries_false_blocks(self):
        g = gate(intel(), vol(allow=False))
        self.assertEqual(g.action, "BLOCK")
        self.assertIn("portfolio_intel_entries_disabled", g.block_reasons)

    def test_wait_holds(self):
        g = gate(intel("WAIT", ["RECONCILIATION_MISMATCH"]), vol())
        self.assertEqual(g.action, "HOLD")
        self.assertEqual(g.block_reasons, ["portfolio_intel_wait", "pi:RECONCILIATION_MISMATCH"])

    def test_candidate_set_wait_does_not_freeze_entries(self):
        # Published gate_decision excludes candidate-set codes.
        self.assertEqual(gate(intel("APPROVE"), vol()).action, "ALLOW")
        # Older doc without gate_decision: a WAIT made only of candidate-set codes is not a hold.
        old = intel("WAIT", ["NO_ELIGIBLE_CANDIDATES"], gate=False)
        self.assertEqual(gate_verdict(old), ("APPROVE", []))
        self.assertEqual(gate(old, vol()).action, "ALLOW")
        old = intel("WAIT", ["NO_ELIGIBLE_CANDIDATES", "PARTIAL_DATA_COVERAGE"], gate=False)
        self.assertEqual(gate_verdict(old), ("REDUCE_SIZE", ["PARTIAL_DATA_COVERAGE"]))
        old = intel("WAIT", ["NO_ELIGIBLE_CANDIDATES", "EXPOSURE_STALE"], gate=False)
        self.assertEqual(gate_verdict(old)[0], "WAIT")

    def test_reduce_size_non_vol_reason_sets_lot_factor(self):
        g = gate(intel("REDUCE_SIZE", ["PORTFOLIO_RISK_BUDGET_HIGH", "VOL_REGIME_HIGH"]), vol("HIGH", 0.75))
        self.assertEqual((g.action, g.lot_factor, g.risk_multiplier), ("REDUCE", 0.75, 0.75))

    def test_reduce_size_vol_only_is_not_applied_twice(self):
        g = gate(intel("REDUCE_SIZE", ["VOL_REGIME_HIGH"]), vol("HIGH", 0.75))
        self.assertIsNone(g.lot_factor)            # the vol cut is the risk multiplier only
        self.assertEqual((g.action, g.risk_multiplier), ("REDUCE", 0.75))

    def test_risk_multiplier_never_above_one(self):
        self.assertEqual(gate(intel(), vol(rm=1.5)).risk_multiplier, 1.0)
        self.assertEqual(gate(intel(), vol(rm=-1)).risk_multiplier, 0.0)
        self.assertEqual(gate(intel("REDUCE_SIZE", ["X"]), vol(), PIGateConfig(reduce_factor=3.0)).lot_factor, 1.0)


class GateStaleAndModeTest(unittest.TestCase):
    def test_missing_passes_flagged(self):
        g = gate(None, None)
        self.assertEqual((g.action, g.checked), ("ALLOW", False))
        self.assertIn("PORTFOLIO_INTEL_UNCHECKED", g.flags)
        self.assertIn("PI_INTEL_MISSING", g.flags)

    def test_stale_passes_flagged_but_fresh_vol_still_applies(self):
        g = gate(intel("REJECT", ["KILL_SWITCH_ACTIVE"], age_ms=121_000), vol("HIGH", 0.75))
        self.assertEqual(g.action, "REDUCE")       # stale REJECT ignored; fresh vol multiplier kept
        self.assertIn("PI_INTEL_STALE", g.flags)
        self.assertIn("PORTFOLIO_INTEL_UNCHECKED", g.flags)

    def test_stale_block_mode(self):
        g = gate(intel(), None, PIGateConfig(on_stale="block"))
        self.assertEqual(g.action, "HOLD")
        self.assertEqual(g.block_reasons, ["portfolio_intel_unavailable"])

    def test_max_age_configurable(self):
        self.assertEqual(gate(intel(age_ms=200_000), vol(age_ms=200_000), PIGateConfig(max_age_sec=300)).checked,
                         True)

    def test_shadow_reports_only(self):
        g = gate(intel("REJECT", ["DAILY_LOSS_LIMIT"]), vol(), PIGateConfig(mode="shadow"))
        self.assertEqual(g.action, "BLOCK")
        self.assertFalse(g.enforced)
        self.assertIn("PI_GATE_SHADOW_BLOCK", g.flags)
        self.assertEqual(run_icare.pi_inputs(g), {})

    def test_off(self):
        g = gate(intel("REJECT", ["X"]), vol(allow=False), PIGateConfig(mode="off"))
        self.assertEqual((g.action, g.block_reasons, g.flags), ("ALLOW", [], []))

    def test_from_env(self):
        env = {"PI_GATE_MODE": "Shadow", "PI_GATE_MAX_AGE_SEC": "60", "PI_GATE_ON_STALE": "block",
               "PI_GATE_REDUCE_FACTOR": "0.5", "PI_GATE_CANDIDATE": "0"}
        with mock.patch.dict(os.environ, env):
            c = PIGateConfig.from_env()
        self.assertEqual(c, PIGateConfig("shadow", 60.0, "block", 0.5, False))
        with mock.patch.dict(os.environ, {"PI_GATE_MODE": "bogus", "PI_GATE_ON_STALE": "x"}):
            self.assertEqual(PIGateConfig.from_env(), PIGateConfig())


class GateCandidateTest(unittest.TestCase):
    def row(self, decision, reasons=(), lots=0, tsym=TSYM, side="CE"):
        return {"symbol": "TCS", "side": side, "tradingsymbol": tsym, "decision": decision,
                "reasons": list(reasons), "lots": lots}

    def test_position_count_wait_holds(self):
        g = gate(intel(candidates=[self.row("WAIT", ["POSITION_COUNT_LIMIT"])]), vol())
        self.assertEqual(g.action, "HOLD")
        self.assertEqual(g.block_reasons, ["portfolio_intel_candidate_wait", "pi:POSITION_COUNT_LIMIT"])

    def test_regime_min_score_reject_blocks(self):
        g = gate(intel(candidates=[self.row("REJECT", ["SCORE_BELOW_REGIME_MIN"])]), vol())
        self.assertEqual((g.action, g.block_reasons[0]), ("BLOCK", "portfolio_intel_candidate_reject"))

    def test_upstream_reasons_ignored(self):
        g = gate(intel(candidates=[self.row("REJECT", ["UPSTREAM_REJECT", "ALREADY_OPEN_OR_PENDING"])]), vol())
        self.assertEqual(g.action, "ALLOW")

    def test_lots_cap_same_contract_only(self):
        self.assertEqual(gate(intel(candidates=[self.row("REDUCE_SIZE", lots=2.0)]), vol()).max_lots, 2)
        self.assertIsNone(gate(intel(candidates=[self.row("APPROVE", lots=2, tsym="OTHER")]), vol()).max_lots)
        self.assertIsNone(gate(intel(candidates=[self.row("APPROVE", lots=2, side="PE")]), vol()).max_lots)

    def test_candidate_rules_off(self):
        i = intel(candidates=[self.row("WAIT", ["POSITION_COUNT_LIMIT"])])
        self.assertEqual(gate(i, vol(), PIGateConfig(candidate_rules=False)).action, "ALLOW")


class ICARESizingTest(unittest.TestCase):
    def test_block_reasons_reject(self):
        res = evaluate(_inp(pi_block_reasons=["portfolio_intel_wait", "pi:RECONCILIATION_MISMATCH"]), _pf(), CFG)
        self.assertEqual((res.status, res.recommended_lots), ("REJECTED", 0))
        self.assertIn("portfolio_intel_wait", res.reasons)
        self.assertIn("pi:RECONCILIATION_MISMATCH", res.reasons)

    def test_baseline_five_lots(self):
        res = evaluate(_inp(), _pf(), CFG)
        self.assertEqual((res.status, res.recommended_lots, res.lots_by_portfolio_intel), ("APPROVED", 5, None))

    def test_lot_factor_rounds_down(self):
        res = evaluate(_inp(pi_lot_factor=0.5), _pf(), CFG)
        self.assertEqual((res.recommended_lots, res.limiting_factor), (2, "portfolio_intel"))
        self.assertIn("PI_SIZE_REDUCED", res.flags)

    def test_max_lots_cap(self):
        self.assertEqual(evaluate(_inp(pi_max_lots=1), _pf(), CFG).recommended_lots, 1)
        self.assertEqual(evaluate(_inp(pi_lot_factor=0.8, pi_max_lots=3), _pf(), CFG).recommended_lots, 3)

    def test_never_scales_up(self):
        self.assertEqual(evaluate(_inp(pi_lot_factor=2.0), _pf(), CFG).recommended_lots, 5)
        self.assertEqual(evaluate(_inp(pi_max_lots=100), _pf(), CFG).recommended_lots, 5)

    def test_zero_lots_rejects(self):
        res = evaluate(_inp(pi_lot_factor=0.1), _pf(), CFG)
        self.assertEqual((res.status, res.recommended_lots), ("REJECTED", 0))
        self.assertIn("portfolio_intel_zero_lots", res.reasons)
        self.assertNotIn("zero_lots_by_portfolio_intel", res.reasons)

    def test_vol_multiplier_applied_once(self):
        # Same HIGH label: spec table 0.7 vs recommender 0.75 -> min = 0.7, never 0.7 x 0.75.
        res = evaluate(_inp(vol_regime="HIGH", pi_risk_multiplier=0.75), _pf(), CFG)
        self.assertEqual((res.vol_multiplier, res.risk_factor), (0.7, 0.7))
        self.assertNotIn("PI_RISK_MULTIPLIER", res.flags)
        # Recommender stricter than the table (UNKNOWN 0.75 vs NORMAL 1.0) -> it replaces M_vol.
        res = evaluate(_inp(vol_regime="NORMAL", pi_risk_multiplier=0.75), _pf(), CFG)
        self.assertEqual((res.vol_multiplier, res.risk_factor, res.pi_risk_multiplier), (0.75, 0.75, 0.75))
        self.assertIn("PI_RISK_MULTIPLIER", res.flags)
        self.assertEqual(evaluate(_inp(pi_risk_multiplier=1.4), _pf(), CFG).vol_multiplier, 1.0)


class ICARERunnerGateTest(unittest.TestCase):
    def setUp(self):
        self.r = FakeRedis()

    def _handle(self, cfg=ENFORCE, **over):
        with mock.patch.object(run_icare, "PI_GATE_CFG", cfg):
            return run_icare.handle_message(self.r, "md:probability", sid(NOW - 1000), prob_msg(**over), {"TCS"},
                                            {"TCS": "IT"}, NOW, max_signal_age_ms=60_000)

    def _docs(self, i, v):
        self.r.set(run_icare.PI_INTEL_KEY, json.dumps(i))
        self.r.set(run_icare.VOL_REGIME_KEY, json.dumps(v))

    def test_missing_docs_pass_flagged(self):
        p = self._handle()
        self.assertEqual(p["status"], "APPROVED", p["reasons"])
        self.assertIn("PORTFOLIO_INTEL_UNCHECKED", json.loads(p["flags"]))
        self.assertEqual(p["pi_gate_action"], "ALLOW")

    def test_missing_docs_block_mode(self):
        p = self._handle(PIGateConfig(on_stale="block"))
        self.assertEqual(p["status"], "REJECTED")
        self.assertIn("portfolio_intel_unavailable", json.loads(p["reasons"]))
        self.assertEqual(p["pi_gate_action"], "HOLD")

    def test_reject_blocks_entry(self):
        self._docs(intel("REJECT", ["MAX_OPEN_POSITIONS"]), vol())
        p = self._handle()
        self.assertEqual(p["status"], "REJECTED")
        self.assertIn("pi:MAX_OPEN_POSITIONS", json.loads(p["reasons"]))
        self.assertEqual(json.loads(p["pi_gate"])["decision"], "REJECT")

    def test_wait_holds_entry_and_reentry(self):
        self._docs(intel("WAIT", ["BREADTH_STALE"]), vol())
        p = self._handle()
        self.assertEqual((p["status"], p["pi_gate_action"]), ("REJECTED", "HOLD"))
        self.assertIn("portfolio_intel_wait", json.loads(p["reasons"]))

    def test_reduce_size_cuts_lots(self):
        self.r.set(run_icare.ACCOUNT_KEY, json.dumps({"ts_ms": NOW, "total_capital": 5_000_000,
                                                      "available_margin": 5_000_000, "day_pnl": 0}))
        base = self._handle()
        self.assertGreaterEqual(int(base["recommended_lots"]), 2)
        self._docs(intel("REDUCE_SIZE", ["CIRCUIT_BREAKER_WARNING"]), vol())
        p = self._handle(PIGateConfig(reduce_factor=0.5))
        self.assertEqual(p["status"], "APPROVED", p["reasons"])
        self.assertEqual(int(p["recommended_lots"]), int(base["recommended_lots"]) // 2)
        self.assertEqual(p["limiting_factor"], "portfolio_intel")

    def test_reduce_to_zero_rejects(self):
        self._docs(intel("REDUCE_SIZE", ["CIRCUIT_BREAKER_WARNING"]), vol())
        p = self._handle(PIGateConfig(reduce_factor=0.5))     # 1 lot x 0.5 -> 0 -> rejected, never rounded up
        self.assertEqual((p["status"], p["recommended_lots"]), ("REJECTED", "0"))
        self.assertIn("portfolio_intel_zero_lots", json.loads(p["reasons"]))

    def test_shadow_does_not_change_result(self):
        self._docs(intel("REJECT", ["KILL_SWITCH_ACTIVE"]), vol(allow=False))
        p = self._handle(PIGateConfig(mode="shadow"))
        self.assertEqual(p["status"], "APPROVED", p["reasons"])
        self.assertIn("PI_GATE_SHADOW_BLOCK", json.loads(p["flags"]))

    def test_off_reads_nothing(self):
        self._docs(intel("REJECT", ["KILL_SWITCH_ACTIVE"]), vol())
        p = self._handle(PIGateConfig(mode="off"))
        self.assertEqual(p["status"], "APPROVED")
        self.assertNotIn("pi_gate", p)


class RecommenderGateDecisionTest(unittest.TestCase):
    def test_empty_candidate_book_is_not_a_portfolio_wait(self):
        b = {"ts_ms": NOW, "breadth_pct": 30.0, "participation": "MIXED", "confidence": 1.0,
             "coverage": {"coverage_pct": 100.0}, "flags": [], "divergence": {"type": None}}
        v = {"ts_ms": NOW, "regime": "NORMAL", "risk_multiplier": 1.0, "allow_new_entries": True, "min_score": 60}
        e = {"ts_ms": NOW, "open_positions": 0, "risk_to_sl": 0.0, "flags": [], "positions": []}
        funds = {"available_cash": 50000, "total_capital": 50000, "open_positions": 0, "ts_ms": NOW}
        res = R.evaluate({"breadth": b, "volatility": v}, [], e, [], funds,
                         {"max_open_trades": 5, "portfolio_risk_limit": 2000.0}, None, None, IntelConfig(), NOW)
        self.assertEqual(res["decision"], "WAIT")
        self.assertIn("NO_ELIGIBLE_CANDIDATES", res["reasons"])
        self.assertEqual((res["gate_decision"], res["gate_reasons"]), ("APPROVE", []))
        res = R.evaluate({"breadth": b, "volatility": v}, [], e, [], funds, {"max_open_trades": 5,
                         "portfolio_risk_limit": 2000.0}, None, {"state": "TRIPPED"}, IntelConfig(), NOW)
        self.assertEqual((res["gate_decision"], res["gate_reasons"]), ("REJECT", ["CIRCUIT_BREAKER_TRIPPED"]))


class RankingMinScoreTest(unittest.TestCase):
    def test_regime_min_score_only_raises(self):
        self.assertEqual(regime_min_score(vol(min_score=85), 70.0, NOW), 85.0)
        self.assertIsNone(regime_min_score(vol(min_score=60), 70.0, NOW))
        self.assertIsNone(regime_min_score(vol(min_score=85, age_ms=200_000), 70.0, NOW))
        self.assertIsNone(regime_min_score(None, 70.0, NOW))
        self.assertIsNone(regime_min_score(vol(min_score=85), 70.0, NOW, PIGateConfig(mode="shadow")))

    def test_runner_context(self):
        r = FakeRedis()
        r.set(rtr.VOL_REGIME_KEY, json.dumps(vol(min_score=85)))
        self.assertEqual(rtr.pi_min_score(r, NOW, ENFORCE), (85.0, ["PI_MIN_SCORE_85"]))
        self.assertEqual(rtr.pi_min_score(r, NOW, PIGateConfig(mode="shadow")), (None, ["PI_MIN_SCORE_SHADOW"]))
        self.assertEqual(rtr.pi_min_score(r, NOW, PIGateConfig(mode="off")), (None, []))
        with mock.patch.object(rtr, "PI_GATE_CFG", ENFORCE):
            ctx, flags = rtr.build_context(r, {}, NOW)
        self.assertEqual(ctx.regime_min_score, 85.0)
        self.assertIn("PI_MIN_SCORE_85", flags)

    def test_engine_demotes_below_regime_min(self):
        from dataclasses import replace

        from tests.test_trade_ranking import CTX, ENGINE, _cand
        res = ENGINE.evaluate(_cand(), CTX)
        self.assertEqual(res.decision, "TAKE_TRADE", res.reject_reasons)
        demoted = ENGINE.evaluate(_cand(), replace(CTX, regime_min_score=res.trade_score + 1))
        self.assertEqual((demoted.decision, demoted.reject_reasons), ("WATCH", ["BELOW_REGIME_MIN_SCORE"]))
        same = ENGINE.evaluate(_cand(), replace(CTX, regime_min_score=res.trade_score))
        self.assertEqual(same.decision, "TAKE_TRADE")


if __name__ == "__main__":
    unittest.main()
