"""Spec §18 Risk Management: volatility / expiry sizing, R_lot with costs, reservations, low capital."""

from __future__ import annotations

import datetime as dt
import json
import unittest
from dataclasses import replace

from app.capital_alloc import Candidate, CapitalConfig, StrikeOption, allocate, option_risk_per_lot
from app.icare import ICAREConfig, evaluate
from app.order_executor.charges import ChargeRates
from app.risk_management import (
    RiskLotConfig, VolSizingConfig, capital_shortfall, classify_vol_regime, days_to_expiry, final_lots,
    lots_by_budget, lots_by_risk, min_capital_shortfall, reservation_from_approval, risk_per_lot,
    time_multiplier, total_reserved, trade_risk_budget, vol_multiplier,
)
from tests.test_icare import _inp, _pf

NO_SLIP = RiskLotConfig(stop_slippage_pct=0.0, include_entry_spread=False)


class SpecWorkedExampleTest(unittest.TestCase):
    """§18.6: E 100, Q 25, SL 92, charges 30/lot, R_allowed 1,000, A_i 8,000 -> 3 lots."""

    def test_risk_per_lot_230(self):
        r = risk_per_lot(100.0, 92.0, 25, cfg=NO_SLIP, charges_override=30.0)
        self.assertEqual(r["price_risk"], 200.0)
        self.assertEqual(r["risk_per_lot"], 230.0)

    def test_lots(self):
        self.assertEqual(lots_by_risk(1000.0, 230.0), 4)
        self.assertEqual(lots_by_budget(8000.0, 100.0, 25, entry_charges=30.0), 3)     # 2,530 per lot
        self.assertEqual(final_lots({"budget": 3, "risk": 4, "liquidity": None}), (3, "budget"))

    def test_slippage_buffer_and_real_charges(self):
        base = risk_per_lot(100.0, 92.0, 25, cfg=NO_SLIP, charges_override=30.0)["risk_per_lot"]
        slip = risk_per_lot(100.0, 92.0, 25, cfg=RiskLotConfig(stop_slippage_pct=2.0, include_entry_spread=True),
                            spread_pct=1.0, charges_override=30.0)
        # stop-out 2 % of 92 = 1.84/unit + half of a 1 % spread on 100 = 0.5/unit -> 2.34 x 25 = 58.5
        self.assertEqual(slip["slippage_buffer"], 58.5)
        self.assertEqual(slip["risk_per_lot"], base + 58.5)
        real = risk_per_lot(100.0, 92.0, 25, rates=ChargeRates(), cfg=NO_SLIP)
        self.assertGreater(real["charges"], 40.0)          # 2 x Rs 20 brokerage + GST + STT ...

    def test_never_rounds_up(self):
        self.assertEqual(lots_by_budget(2529.0, 100.0, 25, 30.0), 0)
        self.assertEqual(final_lots({}), (0, ""))


class VolatilityTableTest(unittest.TestCase):
    def test_spec_multipliers(self):
        cfg = VolSizingConfig()
        self.assertEqual([vol_multiplier(r, cfg) for r in ("LOW", "NORMAL", "HIGH", "EXTREME", "UNKNOWN")],
                         [0.8, 1.0, 0.7, 0.0, 1.0])
        self.assertEqual(vol_multiplier("EXTREME", VolSizingConfig(mult_extreme=0.9)), 0.4)    # clamped 0-0.4
        self.assertEqual(vol_multiplier("EXTREME", VolSizingConfig(mult_extreme=0.3)), 0.3)
        self.assertEqual(vol_multiplier("HIGH", VolSizingConfig(enabled=False)), 1.0)

    def test_classify_most_severe(self):
        self.assertEqual(classify_vol_regime(vix=11.0)[0], "LOW")
        self.assertEqual(classify_vol_regime(vix=16.0)[0], "NORMAL")
        self.assertEqual(classify_vol_regime(vix=24.0)[0], "HIGH")
        self.assertEqual(classify_vol_regime(vix=35.0)[0], "EXTREME")
        reg, src = classify_vol_regime("low_vol", vix=24.0, em_pct=0.5)
        self.assertEqual(reg, "HIGH")
        self.assertEqual(src, {"label": "LOW", "vix": "HIGH", "expected_move": "LOW"})
        self.assertEqual(classify_vol_regime(em_pct=4.5)[0], "EXTREME")
        self.assertEqual(classify_vol_regime("garbage"), ("UNKNOWN", {}))

    def test_time_to_expiry_and_theta(self):
        self.assertEqual(time_multiplier(0, None, 100.0)[0], 0.5)       # expiry day
        self.assertEqual(time_multiplier(2, None, 100.0)[0], 0.75)
        self.assertEqual(time_multiplier(7, None, 100.0)[0], 1.0)
        self.assertEqual(time_multiplier(7, -5.0, 100.0)[0], 0.75)      # 5 %/day theta
        self.assertEqual(time_multiplier(7, -9.0, 100.0)[0], 0.5)
        self.assertEqual(time_multiplier(1, -9.0, 100.0)[0], 0.5)       # min of both
        self.assertEqual(time_multiplier(None, None, None)[0], 1.0)
        self.assertEqual(days_to_expiry("2026-11-26", dt.date(2026, 11, 24)), 2)
        self.assertIsNone(days_to_expiry("", dt.date(2026, 11, 24)))

    def test_trade_risk_budget(self):
        self.assertEqual(trade_risk_budget(7500, 0.7, 0.5, 5000, 4000), 2625.0)
        self.assertEqual(trade_risk_budget(7500, 1.0, 1.0, 1000, None), 1000.0)


class ICARESpecSizingTest(unittest.TestCase):
    CFG = ICAREConfig(margin_buffer_pct=0.0, max_lots_per_trade=50)

    def test_default_rlot_has_charges_and_slippage(self):
        res = evaluate(_inp(), _pf(), self.CFG)
        self.assertEqual(res.price_risk_per_lot, 1250.0)                # 12.5 x 100
        self.assertGreater(res.risk_charges_per_lot, 0)
        self.assertEqual(res.risk_slippage_per_lot, 175.0)              # 2 % of the 87.5 stop x 100
        self.assertAlmostEqual(res.risk_per_lot, 1250.0 + res.risk_charges_per_lot + 175.0, places=2)
        self.assertEqual(res.lots_by_risk, 5)                           # 7,500 / ~1,480 (bare would be 6)
        self.assertGreater(res.cost_per_lot, 10_000.0)                  # E x Q + entry charges

    def test_high_vol_and_expiry_shrink_budget(self):
        base = evaluate(_inp(), _pf(), self.CFG)
        res = evaluate(_inp(vix=25.0, days_to_expiry=0), _pf(), self.CFG)
        self.assertEqual((res.vol_regime, res.vol_multiplier, res.time_multiplier), ("HIGH", 0.7, 0.5))
        self.assertEqual(res.max_risk_allowed, round(base.max_risk_allowed * 0.35, 2))
        self.assertIn("VOL_REGIME_HIGH", res.flags)
        self.assertIn("TIME_DECAY_SCALED", res.flags)
        self.assertLess(res.lots_by_risk, base.lots_by_risk)

    def test_low_vol_scales_08(self):
        res = evaluate(_inp(vol_regime="LOW"), _pf(), self.CFG)
        self.assertEqual(res.vol_multiplier, 0.8)
        self.assertEqual(res.max_risk_allowed, 6000.0)

    def test_extreme_blocks(self):
        res = evaluate(_inp(vol_regime="EXTREME"), _pf(), self.CFG)
        self.assertEqual(res.status, "REJECTED")
        self.assertIn("vol_regime_extreme", res.reasons)
        cfg = replace(self.CFG, vol_sizing=VolSizingConfig(mult_extreme=0.4))
        self.assertEqual(evaluate(_inp(vol_regime="EXTREME"), _pf(), cfg).max_risk_allowed, 3000.0)

    def test_strong_signal_never_lifts_budget(self):
        hi = evaluate(_inp(probability=100, vol_regime="LOW"), _pf(), self.CFG)
        self.assertLessEqual(hi.max_risk_allowed, self.CFG.max_risk_per_trade)

    def test_pending_reservation(self):
        base = evaluate(_inp(), _pf(available_margin=30_000.0), self.CFG)
        res = evaluate(_inp(), _pf(available_margin=30_000.0, reserved_capital=15_000.0), self.CFG)
        self.assertEqual((base.lots_by_margin, res.lots_by_margin), (3, 1))
        self.assertIn("PENDING_RESERVED", res.flags)
        full = evaluate(_inp(), _pf(reserved_risk=37_500.0), self.CFG)          # 5 % of 750k used by pending
        self.assertIn("portfolio_risk_exceeded", full.reasons)

    def test_correlation_cap(self):
        ok = evaluate(_inp(correlated_exposure=0.0), _pf(), self.CFG)
        self.assertEqual(ok.lots_by_correlation, 30)            # 40 % x 750k / 10,000 premium per lot
        capped = evaluate(_inp(correlated_exposure=280_000.0), _pf(), self.CFG)
        self.assertEqual(capped.lots_by_correlation, 2)
        self.assertEqual(capped.limiting_factor, "correlation")
        full = evaluate(_inp(correlated_exposure=300_000.0), _pf(), self.CFG)
        self.assertIn("correlated_exposure_exceeded", full.reasons)
        self.assertIn("CORRELATION_UNCHECKED", evaluate(_inp(), _pf(), self.CFG).flags)

    def test_low_capital_shortfall(self):
        res = evaluate(_inp(), _pf(available_margin=6_000.0), self.CFG)
        self.assertEqual(res.status, "REJECTED")
        self.assertIn("LOW_CAPITAL", res.flags)
        self.assertEqual(res.capital_shortfall, 4_000.0)        # one lot = 10,000 premium (0 % buffer)
        self.assertIsNone(evaluate(_inp(), _pf(), self.CFG).capital_shortfall)


class LowCapitalAndReservationTest(unittest.TestCase):
    def test_shortfall(self):
        self.assertEqual(capital_shortfall(7000.0, 5000.0), 2000.0)        # spec contract C
        self.assertEqual(capital_shortfall(2500.0, 5000.0), 0.0)
        self.assertIsNone(capital_shortfall(None, 5000.0))
        self.assertEqual(min_capital_shortfall([7000.0, 4000.0, None], 1000.0), 3000.0)

    def test_reservation_from_approval(self):
        appr = {"symbol": "sbin", "side": "CE", "recommended_lots": "4", "lot_size": "100", "premium": "50",
                "margin_per_lot": "5050", "risk_per_lot": "700"}
        res = reservation_from_approval("T1", appr)
        self.assertEqual((res.symbol, res.capital, res.risk, res.qty), ("SBIN", 20200.0, 2800.0, 400.0))
        half = reservation_from_approval("T1", appr, filled_units=200)
        self.assertEqual((half.capital, half.risk), (10100.0, 1400.0))
        self.assertIsNone(reservation_from_approval("T1", {}))
        self.assertEqual(total_reserved([res, half]), (30300.0, 4200.0))


class CapitalAllocSpecTest(unittest.TestCase):
    LOOSE = CapitalConfig(max_loss_pct=100.0, max_position_pct=100.0)

    def _cand(self, sym, score, prem):
        return Candidate(sym, "CE", score, 100.0, "TREND", None,
                         (StrikeOption(1.0, sym, sym, prem, 50),))

    def test_min_affordable_lot_from_unallocated_budget(self):
        # 10,000 available -> 6,400 budget; weights 0.9 / 0.1. A (share 5,760) buys one ~5,050 lot;
        # B's share (640) cannot buy its ~1,300 lot, but the ~1,350 left unallocated can.
        out = allocate([self._cand("A", 90, 100.0), self._cand("B", 10, 25.0)], 10_000, self.LOOSE)
        self.assertEqual((out[0].status, out[0].lots), ("OK", 1))
        self.assertEqual((out[1].status, out[1].lots, out[1].binding_limit), ("OK", 1, "min_affordable_lot"))
        off = allocate([self._cand("A", 90, 100.0), self._cand("B", 10, 25.0)], 10_000,
                       replace(self.LOOSE, low_capital_mode=False))
        self.assertEqual(off[1].status, "SKIP")

    def test_shortfall_reported_never_forced(self):
        out = allocate([self._cand("A", 90, 400.0)], 10_000, self.LOOSE)[0]     # 20,000+ per lot
        self.assertEqual(out.status, "SKIP")
        self.assertGreater(out.min_lot_cost, 20_000.0)
        self.assertAlmostEqual(out.capital_shortfall, out.min_lot_cost - 8_000.0, places=2)   # B_new = min(8,000, 10,000 x 80 %)

    def test_risk_per_lot_includes_costs(self):
        o = StrikeOption(1.0, "X", "X", 100.0, 50)
        bare = option_risk_per_lot(o, CapitalConfig(risk_lot=RiskLotConfig(False, 0.0, False)))
        self.assertEqual(bare, 1500.0)
        self.assertGreater(option_risk_per_lot(o), bare + 70.0)     # + charges + 2 % of the 70 stop x 50


class RunnerWiringTest(unittest.TestCase):
    def test_executing_entry_reserves(self):
        import run_icare
        appr = {"symbol": "SBIN", "side": "PE", "recommended_lots": "2", "lot_size": "100", "premium": "50",
                "margin_per_lot": "5000", "risk_per_lot": "800"}
        e = run_icare.executing_entry("T9", "SBIN", appr)
        self.assertEqual((e["reserve_capital"], e["reserve_risk"], e["qty"], e["side"]), (10000.0, 1600.0, 200.0, "PE"))
        blank = run_icare.executing_entry("T9", "SBIN", {})
        self.assertEqual((blank["reserve_capital"], blank["qty"]), (0.0, 0))
        now = 1_800_000_000_000
        pf, _flags = run_icare.portfolio_state({}, [e, {"symbol": "TCS", "entry_premium": 10, "qty": 100}], {}, now,
                                               journal_daily={"realized_pnl": 0})
        self.assertEqual((pf.reserved_capital, pf.reserved_risk), (10000.0, 1600.0))
        self.assertEqual(pf.available_margin, run_icare.TOTAL_CAPITAL - 1000.0)   # executing not double-counted
        self.assertEqual(pf.open_positions, 2)

    def test_market_vol_freshness_and_inputs(self):
        import run_icare

        class R:
            def __init__(self, kv):
                self.kv = kv

            def get(self, k):
                return self.kv.get(k)

        now = 1_800_000_000_000
        r = R({run_icare.VOL_REGIME_KEY: json.dumps({"regime": "HIGH", "ts_ms": now - 1000}),
               run_icare.VIX_KEY: json.dumps({"ltp": 22.5, "ts_ms": now - 1000})})
        self.assertEqual(run_icare.market_vol(r, now), {"vol_regime": "HIGH", "vix": 22.5})
        stale = R({run_icare.VOL_REGIME_KEY: json.dumps({"regime": "HIGH", "ts_ms": now - 10_000_000})})
        self.assertEqual(run_icare.market_vol(stale, now), {"vol_regime": "", "vix": None})
        today = run_icare.ist_today(now).isoformat()
        inp = run_icare.build_inputs({"symbol": "SBIN", "expiry": today, "theta_per_day": "-3", "spread_pct": "0.8"},
                                     {}, {}, market={"vol_regime": "LOW", "vix": None}, now_ms=now, correlated=0.0)
        self.assertEqual((inp.days_to_expiry, inp.theta_per_day, inp.spread_pct, inp.vol_regime),
                         (0, -3.0, 0.8, "LOW"))
        self.assertEqual(inp.correlated_exposure, 0.0)


if __name__ == "__main__":
    unittest.main()
