"""Portfolio Intelligence: breadth, volatility regime, recommender, historical engine, panel, runner."""

from __future__ import annotations

import fnmatch
import json
import math
import os
import unittest

from app.portfolio_intel import breadth as B
from app.portfolio_intel import historical as H
from app.portfolio_intel import recommender as R
from app.portfolio_intel import volatility as V
from app.portfolio_intel.config import IntelConfig
from app.portfolio_intel.panel import panel_view

NOW = 1_800_000_000_000
CFG = IntelConfig()


def tick(ltp, prev=100.0, age_s=1.0, **kw):
    return {"ltp": str(ltp), "c": str(prev), "ts_recv": str(int(NOW - age_s * 1000)), **kw}


# ── breadth ─────────────────────────────────────────────────────────────

class AdvDecTest(unittest.TestCase):
    def test_spec_example_220_stocks(self):
        a = B.adv_dec(150, 50, 20)
        self.assertEqual(a["total"], 220)
        self.assertEqual(a["ad_ratio"], 3.0)
        self.assertEqual(a["breadth_pct"], 50.0)
        # dashboard example: 68.2 % / 22.7 % / 9.1 %
        self.assertEqual((round(a["advancing_pct"], 1), round(a["declining_pct"], 1), round(a["unchanged_pct"], 1)),
                         (68.2, 22.7, 9.1))

    def test_unavailable_not_divide_by_zero(self):
        self.assertIsNone(B.adv_dec(10, 0, 0)["ad_ratio"])
        self.assertEqual(B.adv_dec(10, 0, 0)["breadth_pct"], 100.0)
        z = B.adv_dec(0, 0, 5)
        self.assertIsNone(z["ad_ratio"])
        self.assertIsNone(z["breadth_pct"])
        self.assertIsNone(B.adv_dec(0, 0, 0)["advancing_pct"])


class BreadthTest(unittest.TestCase):
    def test_stale_and_missing_are_not_unchanged(self):
        docs = {"A": tick(101), "B": tick(99), "C": tick(100), "D": tick(105, age_s=600), "E": tick("", prev=100)}
        b = B.compute_breadth(docs, ["A", "B", "C", "D", "E", "F"], {}, NOW, CFG)
        self.assertEqual((b["advancing"], b["declining"], b["unchanged"]), (1, 1, 1))
        cov = b["coverage"]
        self.assertEqual((cov["fresh"], cov["stale"], cov["invalid"], cov["missing"]), (3, 1, 1, 1))
        self.assertEqual(cov["coverage_pct"], 50.0)
        self.assertIn("LOW_COVERAGE", b["flags"])
        self.assertLess(b["confidence"], 0.6)
        self.assertEqual(b["breadth_pct"], 0.0)

    def test_full_coverage_broad_advance(self):
        docs = {s: tick(102) for s in "ABCDEFGHIJ"}
        docs["J"] = tick(98)
        b = B.compute_breadth(docs, list("ABCDEFGHIJ"), {}, NOW, CFG)
        self.assertEqual(b["coverage"]["coverage_pct"], 100.0)
        self.assertEqual(b["breadth_pct"], 80.0)
        self.assertEqual(b["participation"], "BROAD_ADVANCE")
        self.assertEqual(b["confidence"], 1.0)
        self.assertNotIn("LOW_COVERAGE", b["flags"])

    def test_short_term_windows(self):
        h = {"A": [(NOW - 16 * 60_000, 100.0), (NOW - 5 * 60_000, 103.0), (NOW - 60_000, 101.0), (NOW, 102.0)],
             "B": [(NOW - 2 * 60_000, 100.0), (NOW, 99.0)]}
        docs = {"A": tick(102), "B": tick(99)}
        b = B.compute_breadth(docs, ["A", "B"], {}, NOW, CFG, histories=h)
        st = b["short_term"]
        self.assertEqual((st["1m"]["rising"], st["1m"]["falling"]), (1, 1))     # A 101->102, B 100->99
        self.assertEqual((st["5m"]["rising"], st["5m"]["falling"], st["5m"]["measured"]), (0, 1, 1))  # B too young
        self.assertEqual((st["15m"]["rising"], st["15m"]["measured"]), (1, 1))

    def test_momentum_breadth(self):
        h = {"UPACC": [(NOW - 10 * 60_000, 100.0), (NOW - 5 * 60_000, 101.0), (NOW, 104.0)],
             "UPSLOW": [(NOW - 10 * 60_000, 100.0), (NOW - 5 * 60_000, 104.0), (NOW, 105.0)]}
        m = B.momentum_breadth(h, ["UPACC", "UPSLOW"], NOW)
        self.assertEqual((m["strengthening"], m["weakening"]), (1, 1))

    def test_sector_volume_signal_breadth(self):
        docs = {"HDFCBANK": tick(101, tbq=300, tsq=100), "SBIN": tick(99, tbq=100, tsq=100), "TCS": tick(102)}
        sectors = {"HDFCBANK": "BANK", "SBIN": "BANK", "TCS": "IT"}
        cands = [{"side": "CE"}, {"side": "PE"}, {"side": "CE"}, {"side": ""}]
        b = B.compute_breadth(docs, list(docs), sectors, NOW, CFG, candidates=cands)
        self.assertEqual(b["sectors"]["BANK"]["advancing_pct"], 50.0)
        self.assertEqual(b["sectors"]["IT"]["breadth_pct"], 100.0)
        self.assertEqual(b["volume"]["buy_led"], 1)
        self.assertEqual(b["volume"]["imbalance_pct"], round(200 / 600 * 100, 2))
        self.assertEqual(b["signals"], {"bullish": 2, "bearish": 1, "neutral": 1})

    def test_divergence(self):
        series = [(NOW - 14 * 60_000, 100.0, 40.0), (NOW - 5 * 60_000, 100.2, 20.0)]
        d = B.detect_divergence(series + [(NOW, 100.3, 10.0)], NOW, CFG)
        self.assertEqual(d["type"], "BEARISH_DIVERGENCE")
        d = B.detect_divergence([(NOW - 10 * 60_000, 100.0, -30.0), (NOW, 99.7, -5.0)], NOW, CFG)
        self.assertEqual(d["type"], "BULLISH_DIVERGENCE")
        d = B.detect_divergence([(NOW - 10 * 60_000, 100.0, -5.0), (NOW, 100.3, -8.0)], NOW, CFG)
        self.assertEqual(d["type"], "NARROW_RALLY")
        self.assertEqual(B.detect_divergence([(NOW, 100.0, 5.0)], NOW, CFG)["status"], "INSUFFICIENT_HISTORY")

    def test_breadth_series_feeds_divergence_and_flags(self):
        docs = {s: tick(101 if s == "A" else 99.9) for s in "ABCD"}
        docs["A"] = tick(110)   # equal-weight proxy up, breadth negative
        series = [(NOW - 10 * 60_000, 100.0, 30.0)]
        b = B.compute_breadth(docs, list("ABCD"), {}, NOW, CFG, breadth_series=series)
        self.assertEqual(b["index_source"], "EQUAL_WEIGHT_PROXY")
        self.assertEqual(b["divergence"]["type"], "BEARISH_DIVERGENCE")
        self.assertIn("BEARISH_DIVERGENCE", b["flags"])


# ── volatility ──────────────────────────────────────────────────────────

class VolTest(unittest.TestCase):
    def test_realised_vol_annualised(self):
        closes = [100.0]
        for i in range(30):
            closes.append(closes[-1] * math.exp(0.001 if i % 2 else -0.001))
        rv = V.realised_vol(closes, CFG.bars_per_year)
        self.assertAlmostEqual(rv, 0.001 * math.sqrt(30 / 29) * math.sqrt(375 * 252), places=4)
        self.assertIsNone(V.realised_vol([100.0, 101.0], CFG.bars_per_year))

    def test_percentile_and_regimes(self):
        hist = list(range(100))
        self.assertIsNone(V.percentile_rank(50, hist[:5], 30))
        self.assertEqual(V.percentile_rank(50, hist, 30), 50.5)
        self.assertEqual(V.regime_from_percentile(10, CFG), "LOW")
        self.assertEqual(V.regime_from_percentile(50, CFG), "NORMAL")
        self.assertEqual(V.regime_from_percentile(80, CFG), "HIGH")
        self.assertEqual(V.regime_from_percentile(97, CFG), "EXTREME")
        self.assertEqual(V.regime_from_percentile(None, CFG), "UNKNOWN")

    def test_vix_own_history_vs_absolute_fallback(self):
        self.assertEqual(V.vix_regime(30.0, [], CFG)["regime"], "EXTREME")
        self.assertEqual(V.vix_regime(30.0, [], CFG)["source"], "absolute_fallback")
        self.assertEqual(V.vix_regime(11.0, [], CFG)["regime"], "LOW")
        # vs own history a VIX of 30 in a market that has lived at 25-40 is normal
        hist = [25 + i * 0.15 for i in range(100)]
        v = V.vix_regime(30.0, hist, CFG)
        self.assertEqual((v["source"], v["regime"]), ("history", "NORMAL"))

    def test_stock_vs_own_history(self):
        closes = [100 * math.exp(0.002 * (1 if i % 2 else -1)) for i in range(31)]
        quiet = V.stock_vol(closes, 0.2, [5.0] * 40, [0.3] * 40, CFG)    # own history far higher
        self.assertEqual(quiet["regime"], "LOW")
        loud = V.stock_vol(closes, 0.2, [0.01] * 40, [0.1] * 40, CFG)
        self.assertEqual(loud["regime"], "EXTREME")
        thin = V.stock_vol(closes, None, [], [], CFG)
        self.assertEqual(thin["regime"], "UNKNOWN")

    def test_market_unknown_without_history(self):
        m = V.classify_market({"A": {"rv": 0.2, "rv_percentile": None}}, None, [], CFG, now_ms=NOW)
        self.assertEqual(m["regime"], "UNKNOWN")
        self.assertIn("INSUFFICIENT_HISTORY", m["flags"])
        self.assertIn("VIX_UNAVAILABLE", m["flags"])
        self.assertEqual(m["risk_multiplier"], CFG.risk_multiplier["UNKNOWN"])

    def test_market_composite_extreme_component_and_disorderly(self):
        per = {"A": {"rv_percentile": 50, "iv_percentile": 50, "percentile": 50, "rv_spike_ratio": 1.0, "rv": 0.2},
               "B": {"rv_percentile": 40, "iv_percentile": 40, "percentile": 40, "rv_spike_ratio": 1.1, "rv": 0.2}}
        m = V.classify_market(per, 14.0, [], CFG, now_ms=NOW)
        self.assertEqual(m["regime"], "NORMAL")
        self.assertTrue(m["allow_new_entries"])
        m = V.classify_market(per, 40.0, [], CFG)
        self.assertEqual(m["regime"], "HIGH")            # mean pct normal, but VIX EXTREME lifts to HIGH
        self.assertIn("COMPONENT_EXTREME", m["flags"])
        m = V.classify_market(per, 14.0, [], CFG, candidate_spreads=[4.0, 5.0])
        self.assertEqual(m["regime"], "EXTREME")
        self.assertFalse(m["allow_new_entries"])
        self.assertIn("WIDE_SPREADS", m["flags"])
        self.assertEqual(m["min_score"], CFG.extreme_min_score)
        self.assertLessEqual(m["risk_multiplier"], 1.0)

    def test_sector_vol(self):
        per = {"A": {"percentile": 90, "rv": 0.3}, "B": {"percentile": 10, "rv": 0.1}}
        m = V.classify_market(per, None, [], CFG, sectors={"A": "BANK", "B": "IT"})
        self.assertEqual(m["sectors"]["BANK"]["regime"], "HIGH")
        self.assertEqual(m["sectors"]["IT"]["regime"], "LOW")


# ── recommender ─────────────────────────────────────────────────────────

def _breadth(**kw):
    d = {"ts_ms": NOW, "breadth_pct": 30.0, "participation": "MIXED", "confidence": 1.0,
         "coverage": {"coverage_pct": 100.0}, "flags": [], "divergence": {"type": None}}
    d.update(kw)
    return d


def _vol(regime="NORMAL", **kw):
    d = {"ts_ms": NOW, "regime": regime, "risk_multiplier": CFG.risk_multiplier.get(regime, 1.0),
         "allow_new_entries": True, "min_score": CFG.min_candidate_score}
    d.update(kw)
    return d


def _exp(**kw):
    d = {"ts_ms": NOW, "open_positions": 0, "risk_to_sl": 0.0, "deployed": 0.0, "flags": [], "positions": []}
    d.update(kw)
    return d


def _cand(sym, score, side="CE", premium=100.0, lot=50, sl_pct=10.0, **kw):
    return {"symbol": sym, "side": side, "trade_score": score, "premium": premium, "lot_size": lot,
            "initial_stop_loss_pct": sl_pct, "decision": "TAKE_TRADE", **kw}


FUNDS = {"available_cash": 50000, "total_capital": 50000, "open_positions": 0, "ts_ms": NOW}
LIMITS = {"max_open_trades": 10, "portfolio_risk_limit": 2000.0, "max_risk_per_trade": 7500.0}
OPEN_CFG = IntelConfig(max_position_pct=100.0, max_sector_pct=100.0, regime_max_new={"NORMAL": 10, "UNKNOWN": 3})


class CapitalTest(unittest.TestCase):
    def test_spec_example_reserve_and_proportional_budget(self):
        cap = R.capital_budget(50000, 0, IntelConfig(reserve_pct=20.0))
        self.assertEqual((cap["reserve"], cap["deployable"]), (10000.0, 40000.0))
        self.assertEqual(R.proportional_allocation({"A": 90, "B": 70, "C": 40}, cap["deployable"]),
                         {"A": 18000.0, "B": 14000.0, "C": 8000.0})

    def test_pending_orders_reserve_funds(self):
        cap = R.capital_budget(50000, 15000, IntelConfig(reserve_pct=20.0))
        self.assertEqual(cap["deployable"], 25000.0)
        self.assertEqual(R.capital_budget(5000, 0, IntelConfig(reserve_min=6000))["deployable"], 0.0)

    def test_lots_floor_never_round_up(self):
        lots, parts = R.lots_allowed(2000, 750, 18000, 5000)
        self.assertEqual((lots, parts["risk"], parts["budget"]), (2, 2, 3))
        self.assertEqual(R.lots_allowed(700, 750, 18000, 5000)[0], 0)
        self.assertEqual(R.lots_allowed(5000, 750, 18000, 5000, (1,))[0], 1)

    def test_sector_cap_retains_cash_or_redistributes(self):
        scores = {"A": 90, "B": 70, "C": 40}
        groups = {"A": "BANK", "B": "BANK", "C": "IT"}
        alloc = R.capped_allocation(scores, groups, 40000, 40000, 20000, redistribute=False)
        self.assertAlmostEqual(alloc["A"] + alloc["B"], 20000, delta=1)
        self.assertEqual(alloc["C"], 8000.0)
        alloc2 = R.capped_allocation(scores, groups, 40000, 40000, 20000)
        self.assertAlmostEqual(alloc2["A"] + alloc2["B"], 20000, delta=1)
        self.assertEqual(alloc2["C"], 20000.0)                # freed budget went to C up to its sector cap


class EvaluateTest(unittest.TestCase):
    def run_eval(self, cands, breadth=None, vol=None, exposure=None, pending=(), funds=FUNDS, limits=LIMITS,
                 history=None, circuit=None, cfg=OPEN_CFG, sectors=None):
        return R.evaluate({"breadth": breadth or _breadth(), "volatility": vol or _vol()}, cands,
                          exposure or _exp(), list(pending), funds, limits, history, circuit, cfg, NOW, sectors)

    def test_spec_example_three_candidates(self):
        # premium 20 x lot 50 = 1000 per lot, 10 % SL -> 100 risk per lot
        cands = [_cand("A", 90, premium=20), _cand("B", 70, premium=20), _cand("C", 40, premium=20)]
        res = self.run_eval(cands, cfg=IntelConfig(max_position_pct=100.0, max_sector_pct=100.0,
                                                   min_candidate_score=30.0, regime_max_new={"NORMAL": 10}),
                            vol=_vol(min_score=30.0), sectors={"A": "IT", "B": "AUTO", "C": "PHARMA"})
        self.assertEqual(res["capital"]["deployable"], 40000.0)
        rows = {c["symbol"]: c for c in res["candidates"]}
        self.assertEqual((rows["A"]["allocated"], rows["B"]["allocated"], rows["C"]["allocated"]),
                         (18000.0, 14000.0, 8000.0))
        # risk 2000 across the portfolio: A 18 lots by budget but 20 by risk -> 18; B gets the 200 left -> 2 lots
        self.assertEqual(rows["A"]["lots"], 18)
        self.assertEqual(rows["B"]["lots"], 2)
        self.assertEqual(rows["C"]["lots"], 0)
        self.assertEqual(rows["C"]["decision"], "REJECT")
        self.assertEqual(res["decision"], "APPROVE")
        self.assertEqual(res["recommended_positions"], 2)
        self.assertEqual(res["risk"]["remaining"], 2000.0)

    def test_correlated_banking_capped(self):
        cands = [_cand(s, 90 - i, premium=10) for i, s in enumerate(("HDFCBANK", "ICICIBANK", "SBIN"))]
        sectors = {"HDFCBANK": "BANK", "ICICIBANK": "BANK", "SBIN": "BANK"}
        res = self.run_eval(cands, sectors=sectors)
        rows = {c["symbol"]: c for c in res["candidates"]}
        self.assertEqual(rows["SBIN"]["decision"], "WAIT")
        self.assertIn("CORRELATED_SECTOR_LIMIT", rows["SBIN"]["reasons"])
        self.assertIn("SECTOR_CONCENTRATION", res["reasons"])
        self.assertEqual(res["decision"], "REDUCE_SIZE")
        self.assertTrue(res["concentration_warnings"])

    def test_circuit_tripped_rejects_everything(self):
        res = self.run_eval([_cand("A", 95)], circuit={"state": "TRIPPED"})
        self.assertEqual(res["decision"], "REJECT")
        self.assertIn("CIRCUIT_BREAKER_TRIPPED", res["reasons"])
        self.assertEqual(res["recommended_positions"], 0)
        self.assertTrue(all(c["decision"] == "REJECT" for c in res["candidates"]))
        self.assertIn("KILL_SWITCH_ACTIVE", self.run_eval([_cand("A", 95)], circuit={"kill_switch": True})["reasons"])

    def test_daily_loss_and_risk_budget_block(self):
        self.assertEqual(self.run_eval([_cand("A", 95)], exposure=_exp(flags=["DAILY_LOSS_LIMIT"]))["decision"],
                         "REJECT")
        res = self.run_eval([_cand("A", 95)], exposure=_exp(risk_to_sl=2500.0, open_positions=1),
                            funds={**FUNDS, "open_positions": 1})
        self.assertIn("PORTFOLIO_RISK_BUDGET_EXHAUSTED", res["reasons"])
        res = self.run_eval([_cand("A", 95)], exposure=_exp(risk_to_sl=1600.0, open_positions=1),
                            funds={**FUNDS, "open_positions": 1})
        self.assertIn("PORTFOLIO_RISK_BUDGET_HIGH", res["reasons"])

    def test_low_coverage_and_stale_inputs_wait(self):
        res = self.run_eval([_cand("A", 95)], breadth=_breadth(flags=["LOW_COVERAGE"]))
        self.assertEqual(res["decision"], "WAIT")
        self.assertIn("LOW_DATA_COVERAGE", res["reasons"])
        res = self.run_eval([_cand("A", 95)], vol=_vol(ts_ms=NOW - 10 * 60_000))
        self.assertIn("VOLATILITY_STALE", res["reasons"])
        self.assertEqual(res["recommended_positions"], 0)

    def test_reconciliation_mismatch_waits(self):
        res = self.run_eval([_cand("A", 95)], funds={**FUNDS, "open_positions": 2})
        self.assertEqual(res["decision"], "WAIT")
        self.assertIn("RECONCILIATION_MISMATCH", res["reasons"])

    def test_high_vol_reduces_size_and_disorderly_waits(self):
        res = self.run_eval([_cand("A", 95, premium=20)], vol=_vol("HIGH"))
        self.assertEqual(res["decision"], "REDUCE_SIZE")
        row = res["candidates"][0]
        self.assertEqual(row["decision"], "REDUCE_SIZE")
        self.assertIn("VOL_RISK_MULTIPLIER", row["reasons"])
        res = self.run_eval([_cand("A", 95)], vol=_vol("EXTREME", allow_new_entries=False))
        self.assertEqual(res["decision"], "WAIT")
        self.assertIn("DISORDERLY_VOLATILITY", res["reasons"])

    def test_regime_tightens_eligibility_and_count(self):
        res = self.run_eval([_cand("A", 70)], vol=_vol("LOW", min_score=CFG.low_vol_min_score),
                            cfg=IntelConfig())
        self.assertEqual(res["candidates"][0]["decision"], "REJECT")
        self.assertIn("SCORE_BELOW_REGIME_MIN", res["candidates"][0]["reasons"])
        self.assertIn("NO_ELIGIBLE_CANDIDATES", res["reasons"])
        weak = self.run_eval([_cand(s, 90, premium=5) for s in "ABC"], breadth=_breadth(participation="WEAK"),
                             cfg=IntelConfig())
        self.assertEqual(weak["position_count_cap"], CFG.weak_breadth_max_new)

    def test_pending_counts_as_exposure(self):
        pend = [{"trade_id": "t9", "symbol": "A", "side": "CE", "capital": 10000.0, "risk": 500.0}]
        res = self.run_eval([_cand("A", 95), _cand("B", 90, premium=20)], pending=pend)
        self.assertEqual(res["capital"]["pending_reserved"], 10000.0)
        self.assertEqual(res["risk"]["pending"], 500.0)
        rows = {c["symbol"]: c for c in res["candidates"]}
        self.assertIn("ALREADY_OPEN_OR_PENDING", rows["A"]["reasons"])

    def test_no_whole_lot_waits(self):
        res = self.run_eval([_cand("A", 95, premium=1000, sl_pct=2.0)])   # one lot = 50k > 40k budget, risk 1k ok
        self.assertEqual(res["decision"], "WAIT")
        self.assertIn("NO_AFFORDABLE_CANDIDATE", res["reasons"])
        self.assertIn("NO_WHOLE_LOT_BUDGET", res["candidates"][0]["reasons"])

    def test_drift_disabled_cuts_confidence(self):
        res = self.run_eval([_cand("A", 95, premium=20)],
                            history={"model_version": "x", "drift": {"status": "DISABLED"}})
        self.assertIn("MODEL_DRIFT_DISABLED", res["reasons"])
        self.assertEqual(res["ai"]["confidence"], 0.0)
        self.assertIn("NO_VALIDATED_MODEL", self.run_eval([_cand("A", 95, premium=20)])["reasons"])

    def test_ranking_payload_shape(self):
        c = {"symbol": "TCS", "side": "PE", "trade_score": "88", "premium": "12.5", "lot_size": "175",
             "rank_initial_stop_loss_pct": "20", "rank_decision": "TAKE_TRADE", "rank_sector": "IT",
             "rank_feasible_lots": "3", "spread_pct": "0.8"}
        n = R.normalise_candidate(c, {})
        self.assertEqual((n["direction"], n["sector"], n["one_lot_capital"], n["risk_per_lot"], n["max_lots"]),
                         ("BEARISH", "IT", 2187.5, 437.5, 3.0))
        n2 = R.normalise_candidate({"premium": 10, "lot_size": 10, "sl_premium": 8}, {})
        self.assertEqual(n2["risk_per_lot"], 20.0)


# ── historical ──────────────────────────────────────────────────────────

def _trades(n, start=NOW, step=3_600_000, win_every=2, prob=None):
    out = []
    for i in range(n):
        out.append({"trade_id": f"t{i}", "entry_ts_ms": start + i * step, "exit_ts_ms": start + i * step + 600_000,
                    "pnl": 100.0 if i % win_every == 0 else -80.0, "side": "CE" if i % 3 else "PE",
                    "probability": prob if prob is not None else (80 if i % win_every == 0 else 55),
                    "spread_pct": 1.0 + (i % 5) * 0.1})
    return out


class HistoricalTest(unittest.TestCase):
    def test_asof_join_never_uses_later_snapshot(self):
        snaps = [{"ts_ms": 100, "breadth_pct": 10}, {"ts_ms": 200, "breadth_pct": 20}, {"ts_ms": 300, "breadth_pct": 30}]
        rows = H.asof_join([{"entry_ts_ms": 250}, {"entry_ts_ms": 50}, {"entry_ts_ms": 200}], snaps)
        self.assertEqual(rows[0]["mkt_breadth_pct"], 20)
        self.assertIsNone(rows[1]["mkt_ts_ms"])
        self.assertEqual(rows[2]["mkt_breadth_pct"], 20)
        self.assertIsNone(H.asof_join([{"entry_ts_ms": 1000}], snaps, max_gap_ms=100)[0]["mkt_ts_ms"])

    def test_analogues_exclude_future_and_rank_by_distance(self):
        hist = [{"entry_ts_ms": 1, "mkt_breadth_pct": 50, "side": "CE", "pnl": 10},
                {"entry_ts_ms": 2, "mkt_breadth_pct": -40, "side": "PE", "pnl": -5},
                {"entry_ts_ms": 3, "mkt_breadth_pct": 45, "side": "CE", "pnl": 20},
                {"entry_ts_ms": 99, "mkt_breadth_pct": 48, "side": "CE", "pnl": 999}]
        a = H.nearest_analogues({"mkt_breadth_pct": 48, "side": "CE"}, hist, ("mkt_breadth_pct", "side"), k=2,
                                decision_ts=50)
        self.assertEqual(a["n"], 2)
        self.assertEqual(a["eligible_history"], 3)
        self.assertEqual({x["pnl"] for x in a["analogues"]}, {10, 20})
        self.assertEqual(a["win_rate"], 1.0)
        self.assertEqual(H.nearest_analogues({}, hist, ("x",))["status"], "INSUFFICIENT_DATA")

    def test_calibration(self):
        c = H.calibration([0.9] * 10 + [0.1] * 10, [1] * 9 + [0] + [0] * 9 + [1])
        self.assertEqual(c["n"], 20)
        self.assertAlmostEqual(c["ece"], 0.0, places=6)
        self.assertAlmostEqual(c["brier"], 0.09, places=6)
        self.assertEqual(H.calibration([85, 85], [1, -1])["bins"][0]["predicted"], 0.85)   # 0..100 accepted
        self.assertEqual(H.calibration([], [])["status"], "INSUFFICIENT_DATA")

    def test_walk_forward_chronological(self):
        wf = H.walk_forward(_trades(80), n_folds=4, min_train=30, min_test=10)
        self.assertEqual(wf["status"], "OK")
        for f in wf["folds"]:
            self.assertGreaterEqual(f["train"], 30)
        starts = [f["test_from_ms"] for f in wf["folds"]]
        self.assertEqual(starts, sorted(starts))
        # probability perfectly separates winners here -> out-of-sample hit rate 1
        self.assertEqual(wf["oos"]["win_rate"], 0.5)
        self.assertTrue(all(f["hit_rate"] == 1.0 for f in wf["folds"]))
        self.assertEqual(H.walk_forward(_trades(10))["status"], "INSUFFICIENT_DATA")

    def test_walk_forward_excludes_trades_still_open_at_test_start(self):
        rows = _trades(60)
        rows[29]["exit_ts_ms"] = rows[45]["entry_ts_ms"]          # outcome unknown at the first test start
        wf = H.walk_forward(rows, n_folds=2, min_train=29, min_test=10)
        self.assertEqual(wf["folds"][0]["train"], 29)

    def test_psi_and_drift(self):
        ref = [{"probability": 50 + (i % 30), "pnl": 1 if i % 2 else -1} for i in range(200)]
        self.assertLess(H.psi([r["probability"] for r in ref], [r["probability"] for r in ref]), 0.01)
        shifted = [{"probability": 95 + (i % 3), "pnl": -1} for i in range(40)]
        self.assertGreater(H.psi([r["probability"] for r in ref], [r["probability"] for r in shifted]), 0.25)
        d = H.drift_status({"win_rate": 0.5}, shifted, ["probability"], ref)
        self.assertEqual(d["status"], "DISABLED")
        self.assertEqual(d["confidence_multiplier"], 0.0)
        self.assertIn("LIVE_WIN_RATE_BELOW_VALIDATED", d["reasons"])
        ok = H.drift_status({"win_rate": 0.5}, ref[:40], ["probability"], ref)
        self.assertEqual(ok["status"], "OK")
        self.assertEqual(H.drift_status({"win_rate": 0.5}, ref[:5], ["probability"], ref)["status"],
                         "INSUFFICIENT_DATA")

    def test_regime_performance(self):
        p = H.performance_by([{"r": "LOW", "pnl": 10}, {"r": "LOW", "pnl": -5}, {"r": "HIGH", "pnl": 3}], "r")
        self.assertEqual(p["LOW"]["win_rate"], 0.5)
        self.assertEqual(p["HIGH"]["total_net_pnl"], 3)

    def test_build_model_doc(self):
        thin = H.build_model_doc(_trades(5), [], None, NOW, "v")
        self.assertEqual(thin["status"], "INSUFFICIENT_DATA")
        self.assertEqual(thin["drift"]["confidence_multiplier"], 1.0)
        tr = _trades(120)
        snaps = [{"ts_ms": t["entry_ts_ms"] - 60_000, "breadth_pct": 20 if i % 2 else -20, "vol_regime": "NORMAL",
                  "vol_percentile": 50} for i, t in enumerate(tr)]
        doc = H.build_model_doc(tr, snaps, {"breadth_pct": 20, "vol_regime": "NORMAL"}, NOW + 200 * 3_600_000, "v")
        self.assertEqual(doc["status"], "OK")
        self.assertEqual(doc["with_market_state"], 120)
        self.assertEqual(doc["walk_forward"]["status"], "OK")
        self.assertIn("NORMAL", doc["by_vol_regime"])
        self.assertIn(doc["drift"]["status"], ("OK", "DEGRADED", "DISABLED"))
        self.assertEqual(doc["evidence"]["status"], "OK")

    def test_rolling_vol_samples(self):
        pts = [(i * 60_000, 100 * math.exp(0.001 * (1 if i % 2 else -1))) for i in range(100)]
        s = H.rolling_vol_samples(pts, 30, 10, CFG.bars_per_year)
        self.assertEqual(len(s), 7)
        self.assertGreater(s[0]["rv"], 0)


# ── panel + config ──────────────────────────────────────────────────────

class PanelTest(unittest.TestCase):
    def test_spec_layout_values(self):
        breadth = {**B.adv_dec(150, 50, 20), "coverage": {"universe": 220, "coverage_pct": 96.0}, "flags": []}
        intel = {"ts_ms": NOW, "decision": "APPROVE", "exposure": {"open_positions": 4}, "eligible_candidates": 6,
                 "recommended_positions": 4, "concentration_warnings": ["BANK:BULLISH:2_open"]}
        v = panel_view(breadth, {"regime": "NORMAL"}, intel, None, NOW)
        k = dict(v["kpis"])
        self.assertEqual((k["Stocks monitored"], k["Data coverage"], k["Advancing / declining"],
                          k["Active positions"]), ("220", "96%", "150 / 50", "4"))
        self.assertEqual(dict(v["mix"]), {"Advancing": "68.2%", "Declining": "22.7%", "Unchanged": "9.1%"})
        self.assertEqual(dict(v["actions"]), {"Eligible candidates": "6", "Positions within limits": "4",
                                              "Concentration warnings": "1"})
        self.assertEqual(v["headline"]["ad_ratio"], "3.00")

    def test_empty_inputs_render_dashes(self):
        v = panel_view({}, {}, {}, None, NOW)
        self.assertEqual(dict(v["kpis"])["Data coverage"], "—")
        self.assertEqual(v["headline"]["decision"], "NO_DATA")


class ConfigTest(unittest.TestCase):
    def test_from_env(self):
        old = dict(os.environ)
        try:
            os.environ.update({"PI_MIN_COVERAGE_PCT": "70", "PI_SHORT_WINDOWS_MIN": "1,3",
                               "PI_REGIME_MAX_NEW": "HIGH=12", "PI_RV_WINDOW_BARS": "bad"})
            c = IntelConfig.from_env()
            self.assertEqual(c.min_coverage_pct, 70.0)
            self.assertEqual(c.short_windows_min, (1, 3))
            self.assertEqual(c.regime_max_new["HIGH"], 12)
            self.assertEqual(c.regime_max_new["LOW"], 3)
            self.assertEqual(c.rv_window_bars, 30)
        finally:
            os.environ.clear()
            os.environ.update(old)


# ── runner on a fake Redis ──────────────────────────────────────────────

class FakeRedis:
    def __init__(self):
        self.kv, self.lists, self.hashes, self.streams, self.added = {}, {}, {}, {}, []

    def get(self, k):
        return self.kv.get(k)

    def set(self, k, v, ex=None):
        self.kv[k] = v

    def scan_iter(self, match="*", count=None):
        return [k for k in list(self.kv) if fnmatch.fnmatch(k, match)]

    def hgetall(self, k):
        return dict(self.hashes.get(k, {}))

    def lrange(self, k, a, b):
        lst = self.lists.get(k, [])
        return lst[a:] if b == -1 else lst[a:b + 1]

    def lpush(self, k, *v):
        self.lists[k] = list(reversed(v)) + self.lists.get(k, [])

    def ltrim(self, k, a, b):
        self.lists[k] = self.lists.get(k, [])[a:b + 1]

    def xrevrange(self, name, mx="+", mn="-", count=None):
        return list(reversed(self.streams.get(name, [])))[:count]

    def xread(self, streams, count=None, block=None):
        return []

    def xadd(self, name, fields, maxlen=None, approximate=None):
        self.added.append((name, fields))


class RunnerTest(unittest.TestCase):
    def test_run_once_publishes_all_keys(self):
        import run_portfolio_intel as rpi
        r = FakeRedis()
        now = NOW
        r.streams["md:ticks:eq"] = [
            (f"{now - 1000}-{i}", {"symbol": s, "ltp": str(101 + i), "c": "100", "ts_recv": str(now - 1000)})
            for i, s in enumerate(("TCS", "INFY"))]
        r.streams["md:candles:1m"] = [(f"{i}-0", {"symbol": "TCS", "ts_ms": str(now - (40 - i) * 60_000),
                                                  "c": str(100 + (i % 2))}) for i in range(40)]
        r.kv["md:expected_move:latest:TCS"] = json.dumps({"implied_volatility": 0.22})
        r.kv["md:portfolio:exposure"] = json.dumps({"ts_ms": now, "open_positions": 0, "risk_to_sl": 0, "flags": []})
        r.kv["md:account:latest"] = json.dumps({"available_cash": 100000, "total_capital": 100000,
                                                "open_positions": 0, "ts_ms": now})
        r.kv["md:ranking:latest:TCS:CE"] = json.dumps({"symbol": "TCS", "side": "CE", "trade_score": "90",
                                                       "premium": "20", "lot_size": "175",
                                                       "rank_initial_stop_loss_pct": "20",
                                                       "rank_decision": "TAKE_TRADE", "rank_ts_ms": str(now)})
        r.kv["md:circuit:state"] = json.dumps({"state": "ARMED"})
        eng = rpi.Engine(["TCS", "INFY"], {"TCS": "IT", "INFY": "IT"})
        eng.ticks.seed(r)
        snap = eng.run_once(r, now)
        breadth = json.loads(r.kv["md:portfolio:breadth:latest"])
        self.assertEqual((breadth["advancing"], breadth["coverage"]["coverage_pct"]), (2, 100.0))
        vol = json.loads(r.kv["md:vol:regime:latest"])
        self.assertEqual(vol["regime"], "UNKNOWN")                   # no own history yet
        self.assertIn("TCS", vol["per_stock"])
        self.assertEqual(len(r.lists["md:vol:history:TCS"]), 1)      # first own-history sample written
        intel = json.loads(r.kv["md:portfolio:intel:latest"])
        self.assertEqual(intel["decision"], snap["decision"])
        self.assertIn(intel["decision"], R.DECISIONS)
        name, fields = r.added[-1]
        self.assertEqual(name, "md:portfolio:intel:stream")
        self.assertEqual(fields["vol_regime"], "UNKNOWN")
        self.assertEqual(json.loads(fields["data"])["model_version"], CFG.model_version)
        self.assertNotIn("md:position:open:x", r.kv)

    def test_pending_exposure_unfilled_part(self):
        import run_portfolio_intel as rpi
        st = {"trade_id": "t1", "target_lots": 2, "fills": [[10.0, 50, 1, "o"]],
              "command": {"symbol": "tcs", "side": "CE", "lot_size": 50, "margin_used": 2000,
                          "expected_max_loss": 400}}
        p = rpi.pending_exposure(st)
        self.assertEqual((p["symbol"], p["capital"], p["risk"]), ("TCS", 1000.0, 200.0))


if __name__ == "__main__":
    unittest.main()
