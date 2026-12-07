"""ENTRY_GATE_MODE=shadow: confirmation gates recorded, not enforced (2026-12-07)."""

from __future__ import annotations

import unittest

from app.entry_trigger import CONFIRMATION_GATES, entry_trigger, split_fails

# The 2026-12-04 pattern: Module 1 BUY CALL, HTF / OI / greeks phase all NEUTRAL.
BLOCKED_CALL = dict(st_bias="CALL", ema_state="bullish", level_signal="BUY CALL", level="P",
                    htf_bias="NEUTRAL", volume_signal="Strong Bullish Volume",
                    oi_positioning="NEUTRAL", greeks_phase_ce="NEUTRAL", oi_resistance=4200.0)
BLOCKED_PUT = dict(st_bias="PUT", ema_state="bearish", level_signal="BUY PUT", level="S1",
                   htf_bias="NEUTRAL", volume_signal="Bullish Volume",
                   oi_positioning="NEUTRAL", greeks_phase_pe="NEUTRAL", oi_support=300.0,
                   market_breadth="BULLISH")


class EntryGateShadowTest(unittest.TestCase):
    def test_enforce_default_unchanged(self):
        res = entry_trigger(**BLOCKED_CALL)
        self.assertEqual(res.signal, "NEUTRAL")
        self.assertEqual(res.gate_shadow, "")
        self.assertIn("htf_fail(NEUTRAL)", res.reason)

    def test_all_gates_shadowed_emits_buy(self):
        res = entry_trigger(**BLOCKED_CALL, shadow_gates=CONFIRMATION_GATES)
        self.assertEqual(res.signal, "BUY CALL")
        self.assertEqual(res.strength, "strong")                     # strong volume still upgrades
        self.assertEqual(res.oi_target_strike, 4200.0)
        self.assertTrue(res.reason.startswith("shadow_call|"))
        for g in ("htf_fail(NEUTRAL)", "oi_positioning_fail(NEUTRAL)", "greeks_phase_fail(phase_ce=NEUTRAL)"):
            self.assertIn(g, res.gate_shadow)

    def test_put_with_breadth_shadowed(self):
        res = entry_trigger(**BLOCKED_PUT, shadow_gates=CONFIRMATION_GATES)
        self.assertEqual(res.signal, "BUY PUT")
        for g in ("htf_fail", "volume_fail", "oi_positioning_fail", "greeks_phase_fail", "breadth_fail"):
            self.assertIn(g, res.gate_shadow)

    def test_partial_shadow_still_enforces_others(self):
        res = entry_trigger(**BLOCKED_CALL, shadow_gates=("htf", "greeks_phase"))
        self.assertEqual(res.signal, "NEUTRAL")
        self.assertEqual(res.reason, "oi_positioning_fail(NEUTRAL)")

    def test_module1_never_shadowed(self):
        res = entry_trigger(**dict(BLOCKED_CALL, ema_state="bearish"), shadow_gates=CONFIRMATION_GATES)
        self.assertEqual(res.signal, "NEUTRAL")
        self.assertEqual(res.module1_signal, "NEUTRAL")

    def test_all_pass_keeps_aligned_reason(self):
        res = entry_trigger(st_bias="CALL", ema_state="bullish", level_signal="BUY CALL", level="R1",
                            htf_bias="CALL", volume_signal="Bullish Volume",
                            oi_positioning="BULLISH_POSITIONING", greeks_phase_ce="MARKUP",
                            shadow_gates=CONFIRMATION_GATES)
        self.assertEqual((res.signal, res.reason, res.gate_shadow), ("BUY CALL", "aligned_call", ""))

    def test_split_fails(self):
        enforced, shadowed = split_fails(["htf_fail(X)", "breadth_fail(BEARISH)"], {"breadth"})
        self.assertEqual((enforced, shadowed), (["htf_fail(X)"], ["breadth_fail(BEARISH)"]))


class RunnerGateShadowTest(unittest.TestCase):
    def test_runner_emits_buy_with_gate_shadow_field(self):
        import json
        from unittest import mock

        import run_entry_trigger as ret
        from tests import test_fix_core_signals as core

        t = core.EntryTriggerRunnerTests()
        t.setUp()
        t.doCleanups()                                   # drop its enforce pin; patch shadow here
        kv = t._kv(htf=False, oi=False, gp=False)
        kv[ret.REGIME_LATEST_KEY] = json.dumps({"ts_ms": str(t.now), "regime": "BEARISH"})
        with mock.patch.object(ret, "GATE_MODE", "shadow"), \
                mock.patch.object(ret, "SHADOW_GATES", frozenset(CONFIRMATION_GATES)):
            r = core.FakeRedis(kv)
            t._run(r)
        out = r.streams[ret.OUT_STREAM][0]
        self.assertEqual(out["signal"], "BUY CALL")
        self.assertEqual(out["aligned"], "1")
        self.assertEqual(out["gate_mode"], "shadow")
        for g in ("htf_fail", "oi_positioning_fail", "greeks_phase_fail", "breadth_fail(BEARISH)"):
            self.assertIn(g, out["gate_shadow"])


if __name__ == "__main__":
    unittest.main()
