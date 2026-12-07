"""Market Breadth gate at entry (Final Trading Logic: Entry needs Market Breadth = Bullish)."""

from __future__ import annotations

import json
import unittest

from app.entry_trigger import breadth_gate, entry_trigger

ALIGNED_CALL = dict(st_bias="CALL", ema_state="bullish", level_signal="BUY CALL", level="R1",
                    htf_bias="CALL", volume_signal="Bullish Volume",
                    oi_positioning="BULLISH_POSITIONING", greeks_phase_ce="MARKUP")
ALIGNED_PUT = dict(st_bias="PUT", ema_state="bearish", level_signal="BUY PUT", level="S1",
                   htf_bias="PUT", volume_signal="Bearish Volume",
                   oi_positioning="BEARISH_POSITIONING", greeks_phase_pe="MARKUP")


class BreadthGateTest(unittest.TestCase):
    def test_oppose_mode(self):
        self.assertEqual(breadth_gate("BUY CALL", "BEARISH", "oppose"), (False, "breadth_fail(BEARISH)"))
        self.assertTrue(breadth_gate("BUY CALL", "NEUTRAL", "oppose")[0])
        self.assertTrue(breadth_gate("BUY CALL", "", "oppose")[0])
        self.assertFalse(breadth_gate("BUY PUT", "BULLISH", "oppose")[0])

    def test_strict_mode(self):
        self.assertTrue(breadth_gate("BUY CALL", "BULLISH", "strict")[0])
        self.assertFalse(breadth_gate("BUY CALL", "NEUTRAL", "strict")[0])
        self.assertFalse(breadth_gate("BUY CALL", "", "strict")[0])
        self.assertTrue(breadth_gate("BUY PUT", "BEARISH", "strict")[0])

    def test_off_and_none_pass(self):
        self.assertTrue(breadth_gate("BUY CALL", "BEARISH", "off")[0])
        self.assertTrue(breadth_gate("BUY CALL", None, "strict")[0])

    def test_entry_blocked_by_bearish_breadth(self):
        res = entry_trigger(**ALIGNED_CALL, market_breadth="BEARISH")
        self.assertEqual(res.signal, "NEUTRAL")
        self.assertIn("breadth_fail(BEARISH)", res.reason)
        self.assertEqual(res.module1_signal, "BUY CALL")

    def test_spec_combined_entry_bullish_breadth(self):
        # Spec: Breadth Bullish + Volume Bullish + OI Long build-up + Greeks Markup -> BUY CALL
        res = entry_trigger(**ALIGNED_CALL, market_breadth="BULLISH", breadth_mode="strict")
        self.assertEqual(res.signal, "BUY CALL")

    def test_put_mirror(self):
        self.assertEqual(entry_trigger(**ALIGNED_PUT, market_breadth="BULLISH").signal, "NEUTRAL")
        self.assertEqual(entry_trigger(**ALIGNED_PUT, market_breadth="BEARISH", breadth_mode="strict").signal, "BUY PUT")

    def test_legacy_call_without_breadth(self):
        self.assertEqual(entry_trigger(**ALIGNED_CALL).signal, "BUY CALL")


class RunnerBreadthTest(unittest.TestCase):
    def test_runner_reads_regime_and_blocks(self):
        from tests.test_fix_core_signals import FakeRedis, SYM  # reuse the existing fixture
        import run_entry_trigger as ret
        from tests import test_fix_core_signals as core

        t = core.EntryTriggerRunnerTests()
        t.setUp()
        kv = t._kv()
        kv[ret.REGIME_LATEST_KEY] = json.dumps({"ts_ms": str(t.now), "regime": "BEARISH"})
        r = FakeRedis(kv)
        t._run(r)
        out = r.streams.get(ret.OUT_STREAM, [])
        self.assertEqual(out[0]["signal"], "NEUTRAL")
        self.assertIn("breadth_fail(BEARISH)", out[0]["reason"])
        self.assertEqual(out[0]["market_breadth"], "BEARISH")
        self.assertEqual(SYM, out[0]["symbol"])
        t.doCleanups()


if __name__ == "__main__":
    unittest.main()
