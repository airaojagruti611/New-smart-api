"""Portfolio Intelligence follow-up (2026-12-07): shared §18.3 budget rule, correlation-based
candidate limit (ICARE's correlation model), stress test (gap through stops + correlated cluster)."""

from __future__ import annotations

import os
import unittest
from unittest import mock

from app import icare
from app.correlation_risk import CorrelationConfig, CorrelationModel
from app.portfolio_intel import recommender as R
from app.portfolio_intel.config import IntelConfig
from app.portfolio_intel.stress import clusters, correlated_count, gap_loss, pending_gap_loss, stress_test
from app.risk_management import deploy_budget
from tests.test_portfolio_intel import FUNDS, LIMITS, NOW, OPEN_CFG, _breadth, _cand, _exp, _vol

SECTORS = {"HDFCBANK": "BANK", "ICICIBANK": "BANK", "AXISBANK": "BANK", "INFY": "IT", "TCS": "IT"}


def model(sectors=SECTORS, intraday=None):
    return CorrelationModel({}, sectors, CorrelationConfig(), intraday=intraday)


def pos(sym, side="CE", qty=100.0, mark=50.0, risk=500.0, entry=50.0):
    return {"symbol": sym, "side": side, "qty": qty, "mark": mark, "entry_premium": entry, "risk_to_sl": risk,
            "deployed": entry * qty}


class SharedBudgetTest(unittest.TestCase):
    def test_same_as_icare_and_allocator(self):
        cfg = IntelConfig(reserve_pct=20.0, u_max_pct=80.0)
        for total, avail in [(100_000, 100_000), (100_000, 50_000), (100_000, 15_000)]:
            cap = R.capital_budget(avail, 0, cfg, total_capital=total)
            self.assertEqual(cap["deployable"], round(deploy_budget(total, avail, 20, 80)[2], 2))
            self.assertEqual(cap["deployable"], round(icare.deployable_budget(total, avail, icare.ICAREConfig())[1], 2))

    def test_reserve_on_total_capital(self):
        cap = R.capital_budget(50_000, 0, IntelConfig(), total_capital=100_000)
        self.assertEqual((cap["reserve"], cap["deployable"]), (20_000.0, 30_000.0))   # was 40,000 (20 % of 50k)

    def test_u_max_caps(self):
        cap = R.capital_budget(100_000, 0, IntelConfig(reserve_pct=5.0), total_capital=100_000)
        self.assertEqual(cap["deployable"], 80_000.0)

    def test_pending_and_reserve_min(self):
        cap = R.capital_budget(100_000, 30_000, IntelConfig(), total_capital=100_000)
        self.assertEqual(cap["deployable"], 50_000.0)                              # 70k avail - 20k reserve
        self.assertEqual(R.capital_budget(10_000, 0, IntelConfig(reserve_min=9_000), 10_000)["deployable"], 1_000.0)

    def test_env_follows_capital_settings(self):
        with mock.patch.dict(os.environ, {"CAPITAL_U_MAX_PCT": "64", "CAPITAL_RESERVE_PCT": "15"}):
            cfg = IntelConfig.from_env()
        self.assertEqual((cfg.u_max_pct, cfg.reserve_pct), (64.0, 15.0))
        with mock.patch.dict(os.environ, {"CAPITAL_U_MAX_PCT": "64", "PI_U_MAX_PCT": "70"}):
            self.assertEqual(IntelConfig.from_env().u_max_pct, 70.0)                # PI_ wins


class CorrelationCountTest(unittest.TestCase):
    def test_sector_proxy_same_direction(self):
        n, w = correlated_count(model(), ("HDFCBANK", "CE"), [("ICICIBANK", "CE"), ("AXISBANK", "CE"), ("INFY", "CE")],
                                SECTORS, 0.6)
        self.assertEqual(n, 2)
        self.assertEqual({x["symbol"] for x in w}, {"ICICIBANK", "AXISBANK"})

    def test_opposite_direction_not_counted(self):
        self.assertEqual(correlated_count(model(), ("HDFCBANK", "CE"), [("ICICIBANK", "PE")], SECTORS, 0.6)[0], 0)
        self.assertEqual(correlated_count(model(), ("HDFCBANK", "CE"), [("HDFCBANK", "PE")], SECTORS, 0.6)[0], 0)

    def test_cross_sector_correlation_from_returns(self):
        m = model(intraday={("HDFCBANK", "INFY"): 0.8})        # different sectors, but move together
        self.assertEqual(correlated_count(m, ("INFY", "CE"), [("HDFCBANK", "CE")], SECTORS, 0.6)[0], 1)

    def test_no_model_falls_back_to_sector(self):
        self.assertEqual(correlated_count(None, ("HDFCBANK", "CE"), [("ICICIBANK", "CE")], SECTORS, 0.6)[0], 1)
        self.assertEqual(correlated_count(None, ("HDFCBANK", "CE"), [("INFY", "CE")], SECTORS, 0.6)[0], 0)


class StressTest(unittest.TestCase):
    def test_gap_loss(self):
        # mark 50, risk 500 on 100 units -> SL 45; 25 % gap below 45 = 11.25 x 100 extra
        self.assertEqual(gap_loss(pos("A"), 25.0), 1625.0)
        self.assertEqual(gap_loss(pos("A", risk=4900.0), 25.0), 4925.0)            # SL 1.00, 25 % gap = 0.25
        self.assertEqual(gap_loss(pos("A", risk=4900.0), 500.0), 5000.0)           # capped at current value
        self.assertEqual(gap_loss({"qty": 10, "mark": 20}, 25.0), 200.0)           # unknown stop: whole value
        self.assertEqual(pending_gap_loss({"capital": 10_000, "risk": 1000}, 25.0), 1250.0)

    def test_clusters(self):
        bets = [("HDFCBANK", "CE"), ("ICICIBANK", "CE"), ("INFY", "CE"), ("AXISBANK", "PE")]
        self.assertEqual(clusters(model(), bets, SECTORS, 0.6), [[0, 1], [2], [3]])

    def test_stress_summary(self):
        st = stress_test([pos("HDFCBANK"), pos("ICICIBANK"), pos("INFY")], [], model(), SECTORS, 25.0, 0.6)
        self.assertEqual(st["stress_loss"], 3 * 1625.0)
        self.assertEqual(st["cluster_loss"], 2 * 1625.0)
        self.assertEqual(st["worst_cluster"], ["HDFCBANK:CE", "ICICIBANK:CE"])
        self.assertEqual(stress_test([], [], None, {}, 25.0, 0.6)["stress_loss"], 0.0)


class EvaluateIntegrationTest(unittest.TestCase):
    def run_eval(self, cands, exposure=None, limits=LIMITS, corr=None, cfg=OPEN_CFG, pending=()):
        exposure = exposure or _exp()
        funds = dict(FUNDS, open_positions=exposure.get("open_positions", 0))   # account agrees with the book
        return R.evaluate({"breadth": _breadth(), "volatility": _vol()}, cands, exposure, list(pending),
                          funds, limits, None, None, cfg, NOW, SECTORS, corr_model=corr)

    def test_correlated_candidate_waits(self):
        exp = _exp(open_positions=2, positions=[pos("ICICIBANK"), pos("AXISBANK")], risk_to_sl=1000.0)
        res = self.run_eval([_cand("HDFCBANK", 90), _cand("INFY", 80)], exposure=exp, corr=model(),
                            limits=dict(LIMITS, portfolio_risk_limit=20_000.0))
        rows = {c["symbol"]: c for c in res["candidates"]}
        self.assertEqual(rows["HDFCBANK"]["decision"], "WAIT")
        self.assertIn("CORRELATED_POSITION_LIMIT", rows["HDFCBANK"]["reasons"])
        self.assertNotEqual(rows["INFY"]["decision"], "WAIT")
        self.assertTrue(any("correlated_with_2" in w for w in res["concentration_warnings"]))

    def test_without_model_unchanged(self):
        res = self.run_eval([_cand("HDFCBANK", 90)])
        self.assertNotIn("CORRELATED_POSITION_LIMIT", res["candidates"][0]["reasons"])

    def test_stress_flags_reduce_size_only(self):
        exp = _exp(open_positions=2, positions=[pos("HDFCBANK"), pos("ICICIBANK")], risk_to_sl=1000.0)
        res = self.run_eval([], exposure=exp, corr=model(), limits=dict(LIMITS, portfolio_risk_limit=2000.0))
        self.assertIn("STRESS_LOSS_HIGH", res["reasons"])              # 3,250 > 2,000 x 1.5
        self.assertIn("CORRELATED_CLUSTER_RISK", res["reasons"])       # 3,250 > 60 % of 2,000
        self.assertIn("STRESS_LOSS_HIGH", res["gate_reasons"])         # portfolio-wide: the gate sees it
        self.assertEqual(res["stress"]["worst_cluster"], ["HDFCBANK:CE", "ICICIBANK:CE"])
        self.assertNotIn(res["gate_decision"], ("REJECT",))

    def test_stress_quiet_when_small(self):
        exp = _exp(open_positions=1, positions=[pos("INFY", risk=100.0)], risk_to_sl=100.0)
        res = self.run_eval([], exposure=exp, corr=model(), limits=dict(LIMITS, portfolio_risk_limit=20_000.0))
        self.assertNotIn("STRESS_LOSS_HIGH", res["reasons"])
        self.assertNotIn("CORRELATED_CLUSTER_RISK", res["reasons"])


if __name__ == "__main__":
    unittest.main()
