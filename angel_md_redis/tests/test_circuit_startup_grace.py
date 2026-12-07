"""Circuit breaker 2026-12-07: no latched halt from a mid-session start; ICARE liveness check."""

from __future__ import annotations

import json
import unittest
from dataclasses import replace

import run_circuit_breaker as rcb
from app import circuit_breaker as C
from app import circuit_faults as F
from tests.test_circuit_breaker_v2 import NOW, FakeRedis

CFG = C.CircuitConfig()


def sev(findings):
    return [(f.code, f.severity, f.block) for f in findings]


class SilenceRuleTest(unittest.TestCase):
    def test_old_ticks_at_start_block_but_do_not_latch(self):
        old = {"md:ticks:eq": NOW - 600_000}                       # left over from an earlier session
        self.assertEqual(sev(F.check_feed(CFG, NOW, old, True)), [("STALE_FEED", C.SEV_CRITICAL, False)])  # old rule
        self.assertEqual(sev(F.check_feed(CFG, NOW, old, True, watch_since_ms=NOW)),
                         [("STALE_FEED", C.SEV_WARNING, True)])
        self.assertEqual(sev(F.check_feed(CFG, NOW + 301_000, old, True, watch_since_ms=NOW)),
                         [("STALE_FEED", C.SEV_CRITICAL, False)])  # still silent 5 min after the start

    def test_empty_stream_at_start(self):
        self.assertEqual(sev(F.check_feed(CFG, NOW, {"md:ticks:opt": None}, True, watch_since_ms=NOW)),
                         [("STALE_FEED", C.SEV_WARNING, True)])
        self.assertEqual(sev(F.check_feed(CFG, NOW + 301_000, {"md:ticks:opt": None}, True, watch_since_ms=NOW))[0][1],
                         C.SEV_CRITICAL)

    def test_live_feed_and_closed_market(self):
        self.assertEqual(F.check_feed(CFG, NOW, {"md:ticks:eq": NOW - 1000}, True, watch_since_ms=NOW), [])
        self.assertEqual(F.check_feed(CFG, NOW, {"md:ticks:eq": None}, False, watch_since_ms=NOW), [])

    def test_risk_engine(self):
        self.assertEqual(F.check_risk_engine(CFG, NOW, NOW - 5000, True, NOW - 600_000), [])
        self.assertEqual(sev(F.check_risk_engine(CFG, NOW, None, True, NOW)),
                         [("RISK_ENGINE_STOPPED", C.SEV_WARNING, True)])          # not up yet: block, no latch
        self.assertEqual(sev(F.check_risk_engine(CFG, NOW, NOW - 120_000, True, NOW - 600_000)),
                         [("RISK_ENGINE_STOPPED", C.SEV_WARNING, True)])
        self.assertEqual(sev(F.check_risk_engine(CFG, NOW, NOW - 400_000, True, NOW - 600_000)),
                         [("RISK_ENGINE_STOPPED", C.SEV_CRITICAL, False)])        # dead 400 s: latched halt
        self.assertEqual(F.check_risk_engine(CFG, NOW, None, False, NOW), [])


class RunnerStartupTest(unittest.TestCase):
    def setUp(self):
        self._saved = (rcb.FEED_STREAMS, rcb.EXIT_ENGINE_PREFIX, rcb.HEARTBEAT_KEYS, rcb.MARKET_HOURS_ONLY,
                       rcb.RISK_HEARTBEAT_KEY)
        rcb.FEED_STREAMS, rcb.EXIT_ENGINE_PREFIX, rcb.HEARTBEAT_KEYS = ["md:ticks:eq"], "", []
        rcb.MARKET_HOURS_ONLY, rcb.RISK_HEARTBEAT_KEY = True, "md:icare:heartbeat"
        self.cfg = replace(C.CircuitConfig(heartbeat_max_age_sec=60, pnl_jump=10 ** 9, max_open_risk=10 ** 9,
                                           max_capital_deployed=10 ** 9, max_correlated_loss=0), block_clear_sec=0)

    def tearDown(self):
        (rcb.FEED_STREAMS, rcb.EXIT_ENGINE_PREFIX, rcb.HEARTBEAT_KEYS, rcb.MARKET_HOURS_ONLY,
         rcb.RISK_HEARTBEAT_KEY) = self._saved

    def mk(self, r):
        return rcb.CircuitRunner(r, self.cfg, exec_mode="paper", sectors={})

    @staticmethod
    def icare_alive(r, ts):
        r.set("md:icare:heartbeat", json.dumps({"ts_ms": ts, "worker": "icare"}))

    def test_2026_12_04_mid_session_start_does_not_latch(self):
        r = FakeRedis()
        r.streams["md:ticks:eq"] = [(f"{NOW - 3_600_000}-0", {"symbol": "A", "ltp": "10"})]   # 1 h old
        self.icare_alive(r, NOW)
        rn = self.mk(r)
        st = rn.tick(NOW)                                      # pipeline just started, producer not up yet
        self.assertEqual((st.state, st.entry_block, r.get(rcb.KILL_SWITCH_KEY)), (C.WARNING, True, "1"))
        r.streams["md:ticks:eq"].append((f"{NOW + 20_000}-0", {"symbol": "A", "ltp": "10"}))   # feed arrives
        self.icare_alive(r, NOW + 25_000)
        st = rn.tick(NOW + 25_000)
        self.assertEqual((st.state, st.entry_block, r.get(rcb.KILL_SWITCH_KEY)), (C.WARNING, False, None))
        self.assertNotIn("TRIPPED", [f["event"] for _, f in r.streams.get(rcb.EVENTS_STREAM, [])])

    def test_feed_that_never_comes_still_halts(self):
        r = FakeRedis()
        r.streams["md:ticks:eq"] = [(f"{NOW - 3_600_000}-0", {"symbol": "A", "ltp": "10"})]
        rn = self.mk(r)
        for t in range(0, 301_000, 30_000):
            self.icare_alive(r, NOW + t)
            rn.tick(NOW + t)
        self.icare_alive(r, NOW + 302_000)
        st = rn.tick(NOW + 302_000)
        self.assertEqual(st.state, C.TRADING_HALTED)
        self.assertEqual(r.get(rcb.KILL_SWITCH_KEY), "1")

    def test_risk_engine_down_blocks_entries_then_recovers(self):
        r = FakeRedis()
        r.streams["md:ticks:eq"] = [(f"{NOW}-0", {"symbol": "A", "ltp": "10"})]
        rn = self.mk(r)
        st = rn.tick(NOW)                                      # ICARE never wrote a heartbeat
        self.assertEqual((st.state, st.entry_block, r.get(rcb.KILL_SWITCH_KEY)), (C.WARNING, True, "1"))
        r.streams["md:ticks:eq"].append((f"{NOW + 5000}-0", {"symbol": "A", "ltp": "10"}))
        self.icare_alive(r, NOW + 5000)
        st = rn.tick(NOW + 6000)
        self.assertEqual((st.entry_block, r.get(rcb.KILL_SWITCH_KEY)), (False, None))

    def test_risk_engine_dead_latches(self):
        r = FakeRedis()
        rn = self.mk(r)
        for t in range(0, 302_000, 30_000):
            r.streams.setdefault("md:ticks:eq", []).append((f"{NOW + t}-0", {"symbol": "A", "ltp": "10"}))
            st = rn.tick(NOW + t)
        r.streams["md:ticks:eq"].append((f"{NOW + 302_000}-0", {"symbol": "A", "ltp": "10"}))
        st = rn.tick(NOW + 302_000)
        self.assertEqual(st.state, C.TRADING_HALTED)
        self.assertIn("RISK_ENGINE_STOPPED", st.reason)


if __name__ == "__main__":
    unittest.main()
