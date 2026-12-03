"""Spec §18.3 deployable budget, §18.4 score-weighted share (ICARE stop), §18.9 live account verification."""

from __future__ import annotations

import unittest
from dataclasses import replace

import run_icare
from app.icare import deployable_budget, evaluate
from tests.test_icare import CFG, _inp, _pf

ENF = replace(CFG, deploy_mode="enforce")
OFF = replace(CFG, deploy_mode="off", score_alloc_mode="off")
SA = replace(CFG, deploy_mode="off", score_alloc_mode="enforce")
RICH = dict(available_margin=600_000.0)      # total 7.5 L: reserve 1.5 L -> B_new = min(4.5 L, 4.8 L)


class BudgetMathTest(unittest.TestCase):
    def test_spec_example(self):
        # available 50k, reserve 10k (10% of 1 L), U_max 80% -> 40k
        reserve, b_new = deployable_budget(100_000, 50_000, replace(CFG, reserve_pct=10.0, u_max_pct=80.0))
        self.assertEqual((reserve, b_new), (10_000, 40_000))

    def test_u_max_binds(self):
        self.assertEqual(deployable_budget(100_000, 90_000, replace(CFG, reserve_pct=0.0))[1], 72_000)

    def test_reserve_on_total_capital_never_drained(self):
        # after deploying, available falls to the reserve -> nothing left for new entries
        self.assertEqual(deployable_budget(100_000, 20_000, CFG)[1], 0.0)


class DeployBudgetTest(unittest.TestCase):
    def test_shadow_reports_only(self):
        base = evaluate(_inp(), _pf(), OFF)
        res = evaluate(_inp(), _pf(), CFG)                  # default shadow; available 1 L < reserve 1.5 L
        self.assertEqual(res.status, "APPROVED")
        self.assertEqual(res.recommended_lots, base.recommended_lots)
        self.assertEqual((res.deploy_budget, res.lots_by_deploy_budget), (0.0, 0))
        self.assertIn("DEPLOY_BUDGET_SHADOW", res.flags)

    def test_enforce_rejects_when_only_reserve_is_left(self):
        res = evaluate(_inp(), _pf(), ENF)
        self.assertEqual(res.status, "REJECTED")
        self.assertIn("zero_lots_by_deploy_budget", res.reasons)
        self.assertEqual(res.reserve_capital, 150_000.0)

    def test_enforce_not_binding_with_room(self):
        res = evaluate(_inp(), _pf(**RICH), ENF)
        self.assertEqual(res.deploy_budget, 450_000.0)
        self.assertEqual(res.status, "APPROVED", res.reasons)
        self.assertNotEqual(res.limiting_factor, "deploy_budget")

    def test_enforce_limits_lots(self):
        probe = evaluate(_inp(), _pf(**RICH), OFF)
        # budget for exactly 2 lots: available = reserve + 2 lots / (allowing U_max)
        avail = 150_000.0 + 2.5 * probe.cost_per_lot
        res = evaluate(_inp(), _pf(available_margin=avail), ENF)
        self.assertEqual((res.recommended_lots, res.limiting_factor), (2, "deploy_budget"))

    def test_pending_reservations_reduce_budget(self):
        res = evaluate(_inp(), _pf(available_margin=200_000.0, reserved_capital=60_000.0), ENF)
        self.assertEqual(res.deploy_budget, 0.0)            # 2 L - 0.6 L pending < 1.5 L reserve


class ScoreAllocTest(unittest.TestCase):
    def test_enforce_uses_weight_times_icare_budget(self):
        probe = evaluate(_inp(), _pf(**RICH), OFF)
        w = 2.5 * probe.cost_per_lot / 450_000.0           # A_i worth 2.5 lots
        res = evaluate(_inp(score_alloc_weight=w), _pf(**RICH), SA)
        self.assertAlmostEqual(res.score_alloc_capital, round(w * 450_000.0, 2), places=1)
        self.assertEqual((res.recommended_lots, res.limiting_factor), (2, "score_allocation"))
        # the stop is ICARE's own (risk limit unchanged by the allocation)
        self.assertEqual(res.stop_loss_premium, probe.stop_loss_premium)
        self.assertEqual(res.lots_by_risk, probe.lots_by_risk)

    def test_zero_weight_rejects_unless_minimum_affordable_lot(self):
        res = evaluate(_inp(score_alloc_weight=0.0001), _pf(**RICH), SA)
        self.assertIn("zero_lots_by_score_allocation", res.reasons)
        res = evaluate(_inp(score_alloc_weight=0.0001, score_alloc_min_lot=True), _pf(**RICH), SA)
        self.assertEqual((res.status, res.recommended_lots), ("APPROVED", 1))

    def test_enforce_missing_and_side_mismatch(self):
        self.assertIn("score_alloc_unavailable", evaluate(_inp(), _pf(**RICH), SA).reasons)
        res = evaluate(_inp(score_alloc_reason="side_mismatch"), _pf(**RICH), SA)
        self.assertIn("score_alloc_side_mismatch", res.reasons)

    def test_shadow_flags_only(self):
        res = evaluate(_inp(), _pf(**RICH), CFG)
        self.assertEqual(res.status, "APPROVED")
        self.assertIn("SCORE_ALLOC_SHADOW_UNAVAILABLE", res.flags)
        res = evaluate(_inp(score_alloc_weight=0.0001), _pf(**RICH), CFG)
        self.assertEqual(res.status, "APPROVED")
        self.assertIn("SCORE_ALLOC_SHADOW", res.flags)


class AccountVerifiedTest(unittest.TestCase):
    def test_unverified_account_rejects(self):
        res = evaluate(_inp(), _pf(account_verified=False), CFG)
        self.assertEqual(res.status, "REJECTED")
        self.assertIn("account_stale", res.reasons)

    def _state(self, account, mode):
        pf, flags = run_icare.portfolio_state(account, [], {}, 1_000_000, journal_daily={"realized_pnl": 0},
                                              exec_mode=mode)
        return pf, flags

    def test_runner_live_stale_or_fallback_unverified(self):
        now = 1_000_000
        fresh_live = {"ts_ms": now - 1000, "available_margin": 50_000, "total_capital": 100_000, "source": "angel_rms"}
        self.assertTrue(self._state(fresh_live, "live")[0].account_verified)
        stale = dict(fresh_live, ts_ms=now - 10 * 60_000)
        pf, flags = self._state(stale, "live")
        self.assertFalse(pf.account_verified)
        self.assertIn("ACCOUNT_UNVERIFIED", flags)
        self.assertFalse(self._state(dict(fresh_live, source="paper_ledger"), "live")[0].account_verified)
        self.assertFalse(self._state({}, "live")[0].account_verified)

    def test_runner_paper_always_verified(self):
        self.assertTrue(self._state({}, "paper")[0].account_verified)


class RunnerScoreAllocTest(unittest.TestCase):
    NOW = 10_000_000

    def test_score_alloc_doc(self):
        doc = {"ts_ms": self.NOW - 1000, "side": "CE", "weight": "0.25", "binding_limit": "L_risk"}
        self.assertEqual(run_icare.score_alloc(doc, "CE", self.NOW),
                         {"score_alloc_weight": 0.25, "score_alloc_min_lot": False})
        self.assertEqual(run_icare.score_alloc(doc, "PE", self.NOW), {"score_alloc_reason": "side_mismatch"})
        self.assertEqual(run_icare.score_alloc(dict(doc, ts_ms=0), "CE", self.NOW),
                         {"score_alloc_reason": "unavailable"})
        self.assertEqual(run_icare.score_alloc(None, "CE", self.NOW), {"score_alloc_reason": "unavailable"})
        self.assertTrue(run_icare.score_alloc(dict(doc, binding_limit="min_affordable_lot"), "CE",
                                              self.NOW)["score_alloc_min_lot"])

    def test_build_inputs_carries_alloc(self):
        inp = run_icare.build_inputs({"symbol": "SBIN"}, {}, {}, alloc={"score_alloc_weight": 0.3})
        self.assertEqual(inp.score_alloc_weight, 0.3)


if __name__ == "__main__":
    unittest.main()
