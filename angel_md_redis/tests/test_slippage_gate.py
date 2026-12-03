"""Slippage gate in the Order Executor (spec Module 18 §5–§6 enforced) + tick-rounded limit price."""

from __future__ import annotations

import unittest
from dataclasses import replace

from app.order_executor import state as S
from app.order_executor.command import Context
from app.order_executor.engine import build_report, new_state, step
from app.order_executor.market import Quote
from app.order_executor.slippage_gate import calibration_bias
from app.slippage_estimator import SlippagePolicy, evaluate_execution, tick_limit_price
from tests.test_order_executor import CFG, CTX, LOT, RATES, cmd

NOW = 1000
SHADOW = replace(CFG, slippage_gate_mode="shadow")
ENFORCE = replace(CFG, slippage_gate_mode="enforce")
OFF = replace(CFG, slippage_gate_mode="off")
GOOD = dict(gross_ev="20000", charges="200")          # big edge per lot
POOR = dict(gross_ev="10", charges="500")             # costs eat the edge


def quote(levels=((101.0, 4 * LOT), (101.05, 4 * LOT)), bid=100.9, ask=101.0, ts=NOW):
    return Quote(ts_ms=ts, bid=bid, ask=ask, ask_qty=levels[0][1] if levels else None, ask_levels=tuple(levels))


def run(cfg, q, now=NOW, st=None, **icare):
    st = st or new_state(cmd(**icare), 0)
    return step(st, q, CTX, [], now, cfg, RATES)


class ShadowTest(unittest.TestCase):
    def test_shadow_reports_but_never_blocks(self):
        st, actions, events = run(SHADOW, quote(), **POOR)
        self.assertEqual(st.status, S.WORKING)
        self.assertEqual([a["type"] for a in actions], ["PLACE"])
        self.assertEqual(st.slippage_gate["decision"], "REJECT")
        self.assertEqual(st.slippage_gate["reasons"], ["COSTS_EXCEED_EDGE"])
        self.assertEqual(st.cap, 101.50)                       # executor cap unchanged
        validated = next(e for e in events if e["event"] == "VALIDATED")
        self.assertEqual(validated["slippage_gate"]["decision"], "REJECT")
        self.assertEqual(build_report(st, RATES, "paper")["slippage_gate"]["mode"], "shadow")

    def test_off_does_nothing(self):
        st, _a, events = run(OFF, quote(), **POOR)
        self.assertEqual(st.slippage_gate, {})
        self.assertNotIn("slippage_gate", next(e for e in events if e["event"] == "VALIDATED"))


class EnforceTest(unittest.TestCase):
    def test_costs_exceed_edge_rejected_before_any_order(self):
        st, actions, events = run(ENFORCE, quote(), **POOR)
        self.assertEqual(st.status, S.REJECTED_BEFORE_EXECUTION)
        self.assertEqual(st.reject_reasons, ["SLIPPAGE_COSTS_EXCEED_EDGE"])
        self.assertEqual(actions, [])
        self.assertIn("SLIPPAGE_REJECT", [e["event"] for e in events])

    def test_cap_tightened_to_dynamic_limit_on_tick(self):
        # S_max = min(policy 0.505, liquidity = spread 0.10, economics ~6.6) = 0.10 -> cap 101.10 (< 101.50)
        st, actions, _e = run(ENFORCE, quote(), **GOOD)
        self.assertEqual(st.slippage_gate["decision"], "NORMAL")
        self.assertEqual(st.slippage_gate["binding"], "s_liquidity")
        self.assertEqual(st.cap, 101.10)
        self.assertEqual(st.target_lots, 4)
        self.assertEqual(actions[0]["type"], "PLACE")

    def test_cap_never_below_ask(self):
        # liquidity limit is at least a tick: cap stays marketable
        st, _a, _e = run(ENFORCE, quote(levels=((101.0, 4 * LOT),), bid=100.95), **GOOD)
        self.assertGreaterEqual(st.cap, 101.0)

    def test_thin_book_reduces_quantity(self):
        # 1 lot at 101.00, the rest at 102.00: 4 lots would slip 0.75 > S_max 0.10 -> 1 lot inside the limit
        st, _a, _e = run(ENFORCE, quote(levels=((101.0, LOT), (102.0, 10 * LOT))), **GOOD)
        self.assertEqual(st.slippage_gate["decision"], "REDUCE_QUANTITY")
        self.assertEqual(st.target_lots, 1)
        self.assertIn("REDUCED_SLIPPAGE", st.reductions)
        self.assertEqual(st.limiting_factor, "slippage")
        self.assertEqual(st.lot_limits["slippage"], 1)

    def test_no_lot_inside_limit_waits_then_expires(self):
        thin = quote(levels=((101.0, 100.0),))                 # less than one lot visible
        st, actions, events = run(ENFORCE, thin, **GOOD)
        self.assertEqual((st.status, st.block_reason), (S.RECEIVED, "SLIPPAGE_WAIT"))
        self.assertEqual(actions, [])
        self.assertIn("WAIT_LIQUIDITY", [e["event"] for e in events])
        late = NOW + int(ENFORCE.command_ttl_sec * 1000) + 1000
        st, _a, _e = run(ENFORCE, quote(levels=((101.0, 100.0),), ts=late), now=late, st=st)
        self.assertEqual(st.status, S.REJECTED_BEFORE_EXECUTION)

    def test_wait_then_liquidity_returns(self):
        st, _a, _e = run(ENFORCE, quote(levels=((101.0, 100.0),)), **GOOD)
        st, actions, _e = run(ENFORCE, quote(ts=NOW + 500), now=NOW + 500, st=st)
        self.assertEqual(st.status, S.WORKING)
        self.assertEqual(actions[0]["type"], "PLACE")

    def test_calibration_bias_from_context(self):
        c = cmd(**GOOD)
        st = new_state(c, 0)
        bucket = "BUY|LIQ|P100-300|SMALL"
        ctx = replace(CTX, slippage_calib={bucket: {"status": "ACCEPTED", "bias_pct": 0.5}})
        st, _a, _e = step(st, quote(), ctx, [], NOW, ENFORCE, RATES)
        self.assertEqual(st.slippage_gate["bucket"], bucket)
        self.assertEqual(st.slippage_gate["bias_pct"], 0.5)
        # 0.5% of 101 = 0.505 expected slippage > S_max 0.10: a full-size order is not executed
        self.assertNotEqual(st.slippage_gate["decision"], "NORMAL")


class HelpersTest(unittest.TestCase):
    def test_tick_limit_price(self):
        self.assertEqual(tick_limit_price(101.0, 0.237, "BUY", 0.05), 101.20)
        self.assertEqual(tick_limit_price(100.6, 0.237, "SELL", 0.05), 100.40)
        self.assertEqual(tick_limit_price(101.0, 0.02, "BUY", 0.05), 101.0)     # under a tick: stay at the ask
        self.assertEqual(tick_limit_price(100.6, 0.02, "SELL", 0.05), 100.6)
        self.assertEqual(tick_limit_price(10.0, 0.237, "BUY", 0.10), 10.2)

    def test_evaluate_execution_limit_on_tick(self):
        q = Quote(ts_ms=NOW, bid=100.6, ask=101.0, ask_qty=1000, ask_levels=((101.0, 1000.0),))
        ex = evaluate_execution(q, 1, 100, NOW, "BUY", SlippagePolicy(liq_spread_mult=0.59))
        px = ex["recommended_limit_price"]                     # 101 + 0.236 -> 101.20, not 101.236
        self.assertEqual(px, 101.20)
        self.assertAlmostEqual(round(px / 0.05) * 0.05, px)

    def test_calibration_bias(self):
        self.assertEqual(calibration_bias({"B": {"status": "ACCEPTED", "bias_pct": 0.3}}, "B"), 0.3)
        self.assertEqual(calibration_bias({"B": {"status": "INSUFFICIENT_DATA", "bias_pct": 0.3}}, "B"), 0.0)
        self.assertEqual(calibration_bias(None, "B"), 0.0)

    def test_command_carries_charges(self):
        self.assertEqual(cmd(charges="321.5").charges_total, 321.5)
        self.assertIsNone(cmd().charges_total)


if __name__ == "__main__":
    unittest.main()
