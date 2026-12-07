"""Spec §18.9: fresh funds + margin re-check right before every order / slice."""

from __future__ import annotations

import unittest

from app.order_executor import state as S
from app.order_executor.command import Context
from app.order_executor.engine import new_state, step
from app.order_executor.funds_guard import (
    FUNDS_STALE, INSUFFICIENT_FUNDS, funds_snapshot_stale, presend_lots, unreflected_fill_value,
)
from tests.test_order_executor import CFG, LOT, RATES, cmd, q, simulate

NOW = 1_800_000_000_000


class PureTest(unittest.TestCase):
    def test_presend_lots(self):
        self.assertEqual(presend_lots(3, 100.0, 50, 20_000.0, False, 1.0), (3, ""))
        self.assertEqual(presend_lots(3, 100.0, 50, 11_000.0, False, 1.0), (2, "FUNDS_REDUCED"))
        self.assertEqual(presend_lots(3, 100.0, 50, 5_000.0, False, 1.0), (0, INSUFFICIENT_FUNDS))
        self.assertEqual(presend_lots(3, 100.0, 50, 1e9, True, 1.0), (0, FUNDS_STALE))
        self.assertEqual(presend_lots(3, 100.0, 50, None, False, 1.0), (3, ""))     # paper: unknown = no limit

    def test_snapshot_staleness(self):
        good = {"ts_ms": NOW - 10_000, "available_margin": 1, "error": "", "source": "angel_rms"}
        self.assertFalse(funds_snapshot_stale(good, NOW, 120_000, live=True))
        self.assertTrue(funds_snapshot_stale(dict(good, ts_ms=NOW - 200_000), NOW, 120_000, live=True))
        self.assertTrue(funds_snapshot_stale(dict(good, error="rms_error:x"), NOW, 120_000, live=True))
        self.assertTrue(funds_snapshot_stale(dict(good, source="paper_ledger"), NOW, 120_000, live=True))
        self.assertFalse(funds_snapshot_stale(dict(good, source="paper_ledger"), NOW, 120_000, live=False))
        self.assertTrue(funds_snapshot_stale({}, NOW, 120_000, live=False))

    def test_unreflected_fills(self):
        fills = [[100.0, 50, 1000, "a"], [101.0, 50, 3000, "b"]]
        self.assertEqual(unreflected_fill_value(fills, 2000, live=True), 5050.0)    # only the fill after the snapshot
        self.assertEqual(unreflected_fill_value(fills, 2000, live=False), 10050.0)  # paper ledger shows none
        self.assertEqual(unreflected_fill_value([["x"]], 0, live=False), 0.0)


class EngineHookTest(unittest.TestCase):
    """The engine re-checks funds before EACH slice; one-lot depth forces one slice per lot."""

    QUOTES = [(0, lambda now: q(now, 100.45, 100.50, levels=[(100.50, LOT)]))]

    def test_second_slice_blocked_when_funds_drop(self):
        rich = Context(hhmm="10:15", available_margin=1_000_000.0)
        poor = Context(hhmm="10:15", available_margin=50_000.0)       # < one lot (~75,000)
        st, actions = simulate(new_state(cmd(), 0), self.QUOTES, ctx_at=lambda now: rich if now < 300 else poor)
        places = [a for a in actions if a["type"] == "PLACE"]
        self.assertEqual(len(places), 1)
        self.assertEqual(st.status, S.PARTIAL_FILL_TIMEOUT)
        self.assertEqual(st.block_reason, INSUFFICIENT_FUNDS)

    def test_slice_reduced_to_affordable(self):
        two_lot_book = [(0, lambda now: q(now, 100.45, 100.50, levels=[(100.50, 2 * LOT)]))]
        rich = Context(hhmm="10:15", available_margin=1_000_000.0)
        one_lot = Context(hhmm="10:15", available_margin=80_000.0)    # one lot at ~76k incl. buffer
        _st, actions = simulate(new_state(cmd(), 0), two_lot_book,
                                ctx_at=lambda now: rich if now < 300 else one_lot, until_ms=600)
        # slice 1 = 2 lots (depth); slice 2 would be 2 lots but the fresh funds allow only 1
        self.assertEqual([a["lots"] for a in actions if a["type"] == "PLACE"], [2, 1])

    def test_stale_funds_never_places(self):
        stale = Context(hhmm="10:15", available_margin=1_000_000.0, funds_stale=True)
        st, actions, events = step(new_state(cmd(), 0), self.QUOTES[0][1](0), stale, [], 0, CFG, RATES)
        self.assertEqual(actions, [])
        self.assertEqual(st.block_reason, FUNDS_STALE)
        self.assertTrue(any(e["event"] == "FUNDS_RECHECK" and e["reason"] == FUNDS_STALE for e in events))


class RunnerContextTest(unittest.TestCase):
    """run_order_executor builds the fresh funds figure the engine re-checks."""

    def _setup(self, mode, acct):
        import json as _json

        from tests.test_order_executor_runner import T0, FakeRedis, runner
        r = FakeRedis()
        if acct is not None:
            r.set("md:account:latest", _json.dumps(acct))
        rn = runner(r, mode=mode)
        st = new_state(cmd(), T0)
        rn.states[st.trade_id] = st
        return rn, st, T0

    def test_paper_subtracts_inflight_fills(self):
        from tests.test_order_executor_runner import T0
        rn, st, t0 = self._setup("paper", {"ts_ms": T0, "available_margin": 500_000.0, "total_capital": 500_000.0})
        st.fills = [[100.0, LOT, t0 - 5000, "o1"]]           # filled BEFORE the snapshot: paper ledger still lacks it
        ctx = rn.context(st, t0 + 1000)
        self.assertEqual(ctx.available_margin, 500_000.0 - 75_000.0)
        self.assertFalse(ctx.funds_stale)

    def test_live_requires_verified_broker_funds(self):
        from tests.test_order_executor_runner import T0
        fresh = {"ts_ms": T0, "available_margin": 500_000.0, "source": "angel_rms", "error": ""}
        rn, st, t0 = self._setup("live", fresh)
        st.fills = [[100.0, LOT, t0 - 5000, "o1"], [100.0, LOT, t0 + 500, "o2"]]
        ctx = rn.context(st, t0 + 1000)
        self.assertFalse(ctx.funds_stale)
        self.assertEqual(ctx.available_margin, 500_000.0 - 75_000.0)   # only the fill after the RMS snapshot
        for bad in (dict(fresh, error="rms_error:timeout"), dict(fresh, source="paper_ledger"), None):
            rn, st, t0 = self._setup("live", bad)
            self.assertTrue(rn.context(st, t0 + 1000).funds_stale)


def setUpModule():  # breaker per-order caps off (tests/breaker_caps.py; conftest.py is pytest-only)
    from tests import breaker_caps
    breaker_caps.disable()


def tearDownModule():
    from tests import breaker_caps
    breaker_caps.restore()

if __name__ == "__main__":
    unittest.main()
