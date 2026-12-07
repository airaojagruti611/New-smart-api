"""Slippage Estimator follow-up (2026-12-07, spec Module 18 §5 / §7 / §10):
only real fills train the applied calibration; re-check before every re-price / later slice for the
remaining lots; |EXP / |HV market buckets with base fallback; spread cost recorded separately."""

from __future__ import annotations

import json
import unittest
from dataclasses import replace
from unittest import mock

import run_order_executor as roe
import run_slippage_estimator as rse
from app.market_vol import vol_regime_from_docs
from app.order_executor import engine as E
from app.order_executor import state as S
from app.order_executor.command import Context, build_command
from app.order_executor.market import quote_from_bidask
from app.order_executor.slippage_gate import calibration_bias, evaluate_gate
from app.slippage_calibration import base_bucket, bucket_key, join_fill, lookup_calibration, market_tag
from tests import breaker_caps
from tests.test_order_executor_runner import LOT, T0, FakeRedis as ExecRedis, account, book, icare_msg, \
    run_until_done, runner


def setUpModule():
    breaker_caps.disable()


def tearDownModule():
    breaker_caps.restore()


class KV:
    """kv + scan_iter + delete + xadd (enough for run_slippage_estimator's record_error)."""

    def __init__(self):
        self.kv, self.streams = {}, []

    def get(self, k):
        return self.kv.get(k)

    def set(self, k, v, ex=None):
        self.kv[k] = v

    def delete(self, k):
        self.kv.pop(k, None)

    def scan_iter(self, match="*", count=None):
        pre = match.rstrip("*")
        return [k for k in list(self.kv) if k.startswith(pre)]

    def xadd(self, name, fields, maxlen=None, approximate=None):
        self.streams.append((name, fields))


def rec(bucket="BUY|LIQ|P20-100|SMALL", err=0.4):
    return {"trade_id": "T", "tradingsymbol": "X", "bucket": bucket, "model_error_pct": err,
            "estimated_slippage_per_unit": 0.0, "actual_slippage_per_unit": 0.4, "error_per_unit": 0.4}


class LiveOnlyCalibrationTest(unittest.TestCase):
    def test_paper_fill_goes_to_sim_buckets(self):
        r = KV()
        out = rse.record_error(r, rec(), 1000, mode="paper")
        self.assertEqual((out["exec_mode"], out["calibrates"]), ("paper", 0))
        self.assertIn("md:slippage:sim_calib:stats:BUY|LIQ|P20-100|SMALL", r.kv)
        self.assertFalse([k for k in r.kv if k.startswith("md:slippage:calib:")])

    def test_untagged_and_shadow_fills_never_calibrate(self):
        r = KV()
        for m in ("", "shadow"):
            rse.record_error(r, rec(), 1000, mode=m)
        self.assertFalse([k for k in r.kv if k.startswith("md:slippage:calib:")])

    def test_live_fill_calibrates(self):
        r = KV()
        out = rse.record_error(r, rec(), 1000, mode="live")
        self.assertEqual(out["calibrates"], 1)
        self.assertIn("md:slippage:calib:stats:BUY|LIQ|P20-100|SMALL", r.kv)
        self.assertIn("md:slippage:calib:BUY|LIQ|P20-100|SMALL", r.kv)

    def test_fill_mode_from_report(self):
        self.assertEqual(rse.fill_mode({"mode": "LIVE"}), "live")
        self.assertEqual(rse.fill_mode({"exec_mode": "paper"}), "paper")
        self.assertEqual(rse.fill_mode({}), "")

    def test_sim_prefix_is_not_read_as_a_bucket(self):
        self.assertFalse(rse.SIM_CALIB_PREFIX.startswith(rse.CALIB_PREFIX))

    def test_move_existing_calibration_to_sim(self):
        r = KV()
        r.kv["md:slippage:calib:BUY|LIQ|P20-100|SMALL"] = json.dumps({"status": "ACCEPTED", "bias_pct": 0.3})
        r.kv["md:slippage:calib:stats:BUY|LIQ|P20-100|SMALL"] = json.dumps({"n": 40, "errors": []})
        r.kv["md:other"] = "1"
        self.assertEqual(rse.move_calibration_to_sim(r), 2)
        self.assertEqual(json.loads(r.kv["md:slippage:sim_calib:BUY|LIQ|P20-100|SMALL"])["bias_pct"], 0.3)
        self.assertIn("md:slippage:sim_calib:stats:BUY|LIQ|P20-100|SMALL", r.kv)
        self.assertEqual(sorted(r.kv), ["md:other", "md:slippage:sim_calib:BUY|LIQ|P20-100|SMALL",
                                        "md:slippage:sim_calib:stats:BUY|LIQ|P20-100|SMALL"])


class MarketBucketTest(unittest.TestCase):
    def test_tag(self):
        self.assertEqual(market_tag("HIGH"), "HV")
        self.assertEqual(market_tag("extreme"), "HV")
        self.assertEqual(market_tag("NORMAL"), "")
        self.assertEqual(market_tag("", expiry_today=True), "EXP")
        self.assertEqual(market_tag("HIGH", expiry_today=True), "EXP")

    def test_bucket_and_base(self):
        b = bucket_key("BUY", 0.3, 50.0, 10, 100, market="HV")
        self.assertEqual(b, "BUY|LIQ|P20-100|SMALL|HV")
        self.assertEqual(bucket_key("BUY", 0.3, 50.0, 10, 100), "BUY|LIQ|P20-100|SMALL")
        self.assertEqual(bucket_key("BUY", 0.3, 50.0, 10, 100, market="junk"), "BUY|LIQ|P20-100|SMALL")
        self.assertEqual(base_bucket("SELL|LIQ|P20-100|SMALL|EXP|URGENT"), "SELL|LIQ|P20-100|SMALL|URGENT")

    def test_lookup_falls_back_to_base(self):
        calib = {"BUY|LIQ|P20-100|SMALL": {"status": "ACCEPTED", "bias_pct": 0.2}}
        self.assertEqual(lookup_calibration(calib, "BUY|LIQ|P20-100|SMALL|HV")["used_bucket"], "BUY|LIQ|P20-100|SMALL")
        calib["BUY|LIQ|P20-100|SMALL|HV"] = {"status": "ACCEPTED", "bias_pct": 0.5}
        self.assertEqual(calibration_bias(calib, "BUY|LIQ|P20-100|SMALL|HV"), 0.5)
        calib["BUY|LIQ|P20-100|SMALL|HV"] = {"status": "INSUFFICIENT"}
        self.assertEqual(calibration_bias(calib, "BUY|LIQ|P20-100|SMALL|HV"), 0.2)
        self.assertEqual(lookup_calibration({}, "BUY|LIQ|P20-100|SMALL"), {})

    def test_executor_gate_uses_vol_regime_and_expiry(self):
        cmd = build_command(icare_msg(), "T1", "1-0", {"tick": 0.05, "freeze_qty": 15001}, roe.CFG)
        q = quote_from_bidask({"ts_ms": T0, "bid": "100", "ask": "100.2", "ask_depth5_px": "100.2",
                               "ask_depth5": str(10 * LOT)})
        hv = evaluate_gate(cmd, q, Context(hhmm="10:15", vol_regime="HIGH"), T0, "shadow")
        self.assertTrue(hv["bucket"].endswith("|HV"))
        exp = evaluate_gate(cmd, q, Context(hhmm="10:15", vol_regime="HIGH", expiry_today=True), T0, "shadow")
        self.assertTrue(exp["bucket"].endswith("|EXP"))

    def test_vol_regime_reader(self):
        self.assertEqual(vol_regime_from_docs({"regime": "HIGH"}, None), "HIGH")
        self.assertEqual(vol_regime_from_docs(None, {"vix": 35}), "EXTREME")
        self.assertEqual(vol_regime_from_docs({"regime": "NORMAL"}, {"vix": 25}), "HIGH")   # most severe
        self.assertEqual(vol_regime_from_docs(None, None), "")


class SpreadCostSplitTest(unittest.TestCase):
    def test_buy_split(self):
        est = {"entry": {"side": "BUY", "best_price": 101.0, "mid": 100.8, "slippage_per_unit": 0.0,
                         "spread_pct": 0.4}, "bucket": "B"}
        rep = {"trade_id": "T", "average_fill_price": 101.2, "filled_qty": 100}
        out = join_fill(est, rep)
        self.assertAlmostEqual(out["spread_cost_per_unit"], 0.2)
        self.assertAlmostEqual(out["actual_slippage_per_unit"], 0.2)
        self.assertAlmostEqual(out["mid_to_fill"], out["spread_cost_per_unit"] + out["actual_slippage_per_unit"])
        self.assertEqual((out["spread_cost"], out["slippage_cost"]), (20.0, 20.0))

    def test_sell_split(self):
        est = {"entry": {"side": "SELL", "best_price": 100.6, "mid": 100.8, "slippage_per_unit": 0.0}, "bucket": "B"}
        out = join_fill(est, {"trade_id": "T", "average_fill_price": 100.4, "filled_qty": 50})
        self.assertAlmostEqual(out["spread_cost_per_unit"], 0.2)
        self.assertAlmostEqual(out["actual_slippage_per_unit"], 0.2)


def _gate(mode, decision="NORMAL", block=(), wait=False, max_lots=None, cap=None):
    return {"mode": mode, "enforced": mode == "enforce", "decision": decision, "reasons": list(block),
            "block_reasons": [f"SLIPPAGE_{b}" for b in block], "wait": wait, "max_lots": max_lots, "cap": cap}


class ExecutorRecheckTest(unittest.TestCase):
    """1 of 4 lots visible at first; the fake estimator answers NORMAL while all 4 lots remain and
    `later` once some are filled (the re-check is sized for the REMAINING lots)."""

    def run_case(self, mode, later, quotes=None, full=None):
        calls = []

        def fake(cmd, q, ctx, now_ms, m):
            calls.append(cmd.requested_lots)
            return (full or (lambda x: _gate(x)))(m) if cmd.requested_lots == 4 else later(m)

        r = ExecRedis()
        quotes = quotes or [(0, 100.0, 101.0, [(101.0, LOT)])]
        book(r, T0, *quotes[0][1:])
        account(r, T0)
        rn = runner(r)
        rn.cfg = replace(rn.cfg, slippage_gate_mode=mode)
        with mock.patch.object(E, "slippage_gate", side_effect=fake):
            tid = rn.on_icare(f"{T0}-0", icare_msg(), T0)
            run_until_done(rn, r, T0 + 500, quotes)
        rep = json.loads(r.get(f"md:exec:latest:{tid}"))
        return rep, calls, r.streams.get("md:exec", [])

    def test_enforce_reject_on_next_slice_stops_and_keeps_fills(self):
        rep, calls, ev = self.run_case("enforce", lambda m: _gate(m, "REJECT", block=["COSTS_EXCEED_EDGE"]))
        self.assertEqual((rep["execution_status"], rep["filled_lots"]), (S.PARTIAL_FILL_STOPPED, 1))
        self.assertIn(3, calls)
        self.assertEqual(rep["slippage_recheck"]["decision"], "REJECT")
        self.assertEqual(rep["slippage_recheck"]["remaining_lots"], 3)
        self.assertTrue(any(e.get("event") == "SLIPPAGE_REJECT" and e.get("at") == "SLICE" for e in ev))

    def test_enforce_reject_on_reprice_aborts_before_any_fill(self):
        n = [0]

        def full(m):          # NORMAL at sizing (_start), REJECT at the first re-price
            n[0] += 1
            return _gate(m) if n[0] == 1 else _gate(m, "REJECT", block=["COSTS_EXCEED_EDGE"])

        rep, _calls, ev = self.run_case("enforce", lambda m: _gate(m), full=full)
        self.assertEqual((rep["execution_status"], rep["filled_lots"]), (S.ABORTED_SLIPPAGE_LIMIT, 0))
        self.assertTrue(any(e.get("event") == "SLIPPAGE_REJECT" and e.get("at") == "MODIFY" for e in ev))

    def test_shadow_only_records(self):
        rep, _calls, ev = self.run_case("shadow", lambda m: _gate(m, "REJECT", block=["COSTS_EXCEED_EDGE"]))
        self.assertGreaterEqual(rep["filled_lots"], 1)
        self.assertNotEqual(rep["execution_status"], S.ABORTED_SLIPPAGE_LIMIT)
        self.assertEqual(rep["slippage_recheck"]["decision"], "REJECT")
        self.assertFalse(any(e.get("event") == "SLIPPAGE_REJECT" for e in ev))
        rechecks = [e for e in ev if e.get("event") == "SLIPPAGE_RECHECK"]
        self.assertEqual([e["decision"] for e in rechecks], ["NORMAL", "REJECT"])   # recorded on change only

    def test_enforce_max_lots_caps_next_slice(self):
        quotes = [(0, 100.0, 101.0, [(101.0, LOT)]), (2500, 100.0, 101.0, [(101.0, 3 * LOT)])]
        _rep, _calls, ev = self.run_case("enforce", lambda m: _gate(m, "REDUCE_QUANTITY", max_lots=1), quotes)
        placed = [int(e["lots"]) for e in ev if e.get("event") == "ORDER_PLACED"]
        self.assertGreaterEqual(len(placed), 2, placed)
        self.assertTrue(all(n == 1 for n in placed), placed)

    def test_no_cap_control(self):
        quotes = [(0, 100.0, 101.0, [(101.0, LOT)]), (2500, 100.0, 101.0, [(101.0, 3 * LOT)])]
        _rep, _calls, ev = self.run_case("enforce", lambda m: _gate(m), quotes)
        placed = [int(e["lots"]) for e in ev if e.get("event") == "ORDER_PLACED"]
        self.assertGreater(max(placed), 1, placed)

    def test_enforce_wait_places_nothing_more(self):
        rep, _calls, ev = self.run_case("enforce", lambda m: _gate(m, "REDUCE_OR_WAIT", wait=True))
        self.assertEqual(rep["filled_lots"], 1)
        self.assertEqual(sum(1 for e in ev if e.get("event") == "ORDER_PLACED"), 1)
        self.assertEqual(rep["execution_status"], S.PARTIAL_FILL_TIMEOUT)


if __name__ == "__main__":
    unittest.main()
