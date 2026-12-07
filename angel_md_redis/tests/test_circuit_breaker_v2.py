"""
Module 16/17 (-3.docx §17) additions: prototype caps, net-of-charges P&L, hard limits, 7-state
machine, recovery + authorised reset, fault monitor, three-way reconciliation, dashboard writes.
"""

from __future__ import annotations

import json
import math
import os
import unittest
from dataclasses import replace
from unittest import mock

import run_circuit_breaker as rcb
from app import circuit_breaker as C
from app import circuit_dashboard as CD
from app import circuit_faults as F
from app import circuit_reconcile as R
from app.order_executor.charges import ChargeRates, charges
from tests.test_circuit_breaker_runner import FakeRedis, put_pos

NOW = 1_800_000_000_000            # Fri 2027-01-15 13:30 IST (market open)
DAY0 = rcb.ist_day_start_ms(NOW)
RATES = ChargeRates()


def pos(tid="T1", qty=100.0, entry=100.0, last=100.0, **kw):
    d = dict(trade_id=tid, tradingsymbol="X" + tid + "CE", symbol="X", side="CE", qty=qty, orig_qty=qty,
             entry_premium=entry, last_premium=last, sl_premium=entry * 0.8, lot_size=50, entry_ts_ms=NOW - 3_600_000)
    d.update(kw)
    return d


def codes(fs):
    return sorted(f.code for f in fs)


class Defaults(unittest.TestCase):
    def test_prototype_caps(self):
        c = C.CircuitConfig()
        self.assertEqual((c.daily_loss_cap, c.max_loss_per_trade, c.max_entries_per_day, c.max_consecutive_losses),
                         (4500.0, 1500.0, 5, 3))
        self.assertEqual((c.pnl_basis, c.net_of_charges, c.critical_fault_response), ("total", True, "exit"))

    def test_env_overrides(self):
        env = {"CB_DAILY_LOSS_CAP": "5000", "CB_MAX_ENTRIES_PER_DAY": "7", "CB_MAX_CONSECUTIVE_LOSSES": "2",
               "CB_PNL_BASIS": "REALIZED", "CB_CRITICAL_FAULT_RESPONSE": "alert", "CB_PNL_NET_OF_CHARGES": "0",
               "CB_OPERATORS": "Asha, ravi", "CB_MAX_ORDER_VALUE": "50000"}
        with mock.patch.dict(os.environ, env):
            c = C.CircuitConfig.from_env()
        self.assertEqual((c.daily_loss_cap, c.max_entries_per_day, c.max_consecutive_losses, c.pnl_basis,
                          c.critical_fault_response, c.net_of_charges, c.operators, c.max_order_value),
                         (5000.0, 7, 2, "realized", "alert", False, ("asha", "ravi"), 50000.0))

    def test_bad_toggle_values_fall_back(self):
        with mock.patch.dict(os.environ, {"CB_PNL_BASIS": "both", "CB_CRITICAL_FAULT_RESPONSE": "panic"}):
            c = C.CircuitConfig.from_env()
        self.assertEqual((c.pnl_basis, c.critical_fault_response), ("total", "exit"))


class NetPnl(unittest.TestCase):
    def test_flat_position_costs_round_trip_charges(self):
        p = pos()
        expect = charges("BUY", 10000, 1, RATES)["total"] + charges("SELL", 10000, 1, RATES)["total"]
        self.assertAlmostEqual(C.position_charges(p, RATES), expect, places=2)
        self.assertAlmostEqual(C.position_net_pnl(p, RATES), -expect, places=2)

    def test_reported_entry_charges_and_partial_share(self):
        p = pos(qty=50, orig_qty=100, context={"entry_charges": "40"})
        self.assertAlmostEqual(C.position_charges(p, RATES), 20 + charges("SELL", 5000, 1, RATES)["total"], places=2)

    def test_realized_from_journal_not_charged_again(self):
        cfg = C.CircuitConfig()
        s = C.session_pnl(cfg, -1000.0, [], RATES)
        self.assertEqual((s["realized"], s["total"], s["basis_pnl"]), (-1000.0, -1000.0, -1000.0))

    def test_spec_example_cap_5000(self):
        """Spec §17.2.1: cap 5,000; net P&L reaches -5,000 -> block entries + configured emergency response."""
        cfg = C.CircuitConfig(daily_loss_cap=5000)
        fs = C.check_loss_caps(cfg, -5000.0, [], RATES)
        self.assertEqual([(f.code, f.severity) for f in fs], [("DAILY_LOSS_CAP", C.SEV_CRITICAL)])
        self.assertEqual(C.worst(C.apply_fault_response(cfg, fs)), C.SEV_EMERGENCY)          # exit policy
        alert = replace(cfg, critical_fault_response="alert")
        self.assertEqual(C.worst(C.apply_fault_response(alert, fs)), C.SEV_CRITICAL)        # halt + alert
        self.assertEqual(C.check_loss_caps(cfg, -3000.0, [], RATES), [])

    def test_unrealized_counts_unless_realized_only(self):
        p = pos(qty=100, entry=100, last=70)                           # -3000 gross, ~-3060 net
        total = C.CircuitConfig()
        self.assertIn("DAILY_LOSS_CAP", codes(C.check_loss_caps(total, -2000.0, [p], RATES)))
        realized_only = replace(total, pnl_basis="realized")
        self.assertNotIn("DAILY_LOSS_CAP", codes(C.check_loss_caps(realized_only, -2000.0, [p], RATES)))

    def test_charges_tip_a_trade_over_the_cap(self):
        cfg = C.CircuitConfig()
        p = pos(qty=100, entry=100, last=85.2)                         # gross -1480, net ~ -1545
        self.assertEqual([(f.code, f.key) for f in C.check_loss_caps(cfg, 0.0, [p], RATES)], [("TRADE_LOSS_CAP", "T1")])
        self.assertEqual(C.check_loss_caps(replace(cfg, net_of_charges=False), 0.0, [p], RATES)[0].severity, C.SEV_WARNING)


class SessionLimits(unittest.TestCase):
    def closed(self, tid, pnl, exit_ms, entry_ms=None):
        return {"trade_id": tid, "pnl": pnl, "exit_ts_ms": exit_ms, "entry_ts_ms": entry_ms or exit_ms - 500}

    def test_entries_and_streak(self):
        cl = [self.closed("a", 100, DAY0 + 1000), self.closed("b", -50, DAY0 + 2000), self.closed("c", -20, DAY0 + 3000),
              self.closed("old", -10, DAY0 - 5000)]
        s = C.session_stats(cl, [pos("d", entry_ts_ms=DAY0 + 4000), pos("y", entry_ts_ms=DAY0 - 1)], DAY0)
        self.assertEqual((s["entries_today"], s["loss_streak"]), (4, 2))

    def test_reset_restarts_streak(self):
        cl = [self.closed(t, -10, DAY0 + i * 1000) for i, t in enumerate("abc", 1)]
        self.assertEqual(C.session_stats(cl, [], DAY0)["loss_streak"], 3)
        self.assertEqual(C.session_stats(cl, [], DAY0, streak_since_ms=DAY0 + 2500)["loss_streak"], 1)

    def test_check_session(self):
        cfg = C.CircuitConfig()
        self.assertEqual(C.check_session(cfg, 4, 2), [])
        f = C.check_session(cfg, 5, 0)[0]
        self.assertEqual((f.code, f.severity, f.block), ("MAX_ENTRIES_REACHED", C.SEV_WARNING, True))
        self.assertEqual(C.check_session(cfg, 6, 0)[0].severity, C.SEV_CRITICAL)
        self.assertEqual([(f.code, f.severity) for f in C.check_session(cfg, 3, 3)],
                         [("CONSECUTIVE_LOSSES", C.SEV_CRITICAL)])


class HardLimits(unittest.TestCase):
    cfg = C.CircuitConfig(max_open_positions=2, max_capital_deployed=20000, max_open_risk=10000,
                          max_correlated_loss=1000, daily_loss_cap=100000)

    def test_open_positions(self):
        ps = [pos("a", qty=1, sl_premium=99), pos("b", qty=1, sl_premium=99)]
        f = [x for x in C.check_limits(self.cfg, ps) if x.code == "OPEN_POSITIONS_LIMIT"][0]
        self.assertTrue(f.block and f.severity == C.SEV_WARNING)
        ps.append(pos("c", qty=1, sl_premium=99))
        self.assertEqual([x.severity for x in C.check_limits(self.cfg, ps) if x.code == "OPEN_POSITIONS_LIMIT"], [C.SEV_CRITICAL])

    def test_capital_and_open_risk(self):
        fs = C.check_limits(self.cfg, [pos("a", qty=200, entry=100, sl_premium=50)])     # 20000 deployed, 10000 risk
        self.assertEqual({f.code: (f.severity, f.block) for f in fs if f.code in ("CAPITAL_DEPLOYED", "OPEN_RISK")},
                         {"CAPITAL_DEPLOYED": (C.SEV_WARNING, True), "OPEN_RISK": (C.SEV_WARNING, True)})
        fs = C.check_limits(self.cfg, [pos("a", qty=300, entry=100, sl_premium=0)])      # no stop -> full premium
        self.assertIn(("OPEN_RISK", C.SEV_CRITICAL), [(f.code, f.severity) for f in fs])

    def test_open_risk_vs_remaining_budget(self):
        cfg = C.CircuitConfig()
        fs = C.check_limits(cfg, [pos("a", qty=100, entry=20, sl_premium=10)], basis_pnl=-4000)   # 1000 risk > 500 left
        self.assertIn("OPEN_RISK_EXCEEDS_BUDGET", codes(fs))
        self.assertNotIn("OPEN_RISK_EXCEEDS_BUDGET", codes(C.check_limits(cfg, [pos("a", qty=100, entry=20, sl_premium=10)])))

    def test_correlated_loss_by_sector_and_side(self):
        a = pos("a", symbol="TCS", qty=100, entry=100, last=95)
        b = pos("b", symbol="INFY", qty=100, entry=100, last=95)
        put = pos("c", symbol="HCLTECH", side="PE", qty=100, entry=100, last=80)
        sectors = {"TCS": "IT", "INFY": "IT", "HCLTECH": "IT"}
        fs = [f for f in C.check_limits(self.cfg, [a, b, put], sector_of=sectors) if f.code == "CORRELATED_LOSS"]
        self.assertEqual([(f.key, f.severity) for f in fs], [("IT:CE", C.SEV_CRITICAL)])
        self.assertEqual([f for f in C.check_limits(self.cfg, [a, b]) if f.code == "CORRELATED_LOSS"], [])  # no sectors

    def test_order_limits(self):
        cfg = C.CircuitConfig(max_order_qty=1000, max_order_lots=4, max_order_value=50000)
        self.assertEqual(C.order_violations(cfg, 1200, 50, 6), ["MAX_ORDER_QTY", "MAX_ORDER_LOTS", "MAX_ORDER_VALUE"])
        self.assertEqual(C.order_violations(cfg, 500, 10, 2), [])
        fs = C.check_orders(cfg, [{"trade_id": "t", "qty": "500", "price": "120", "lots": "2"}])
        self.assertEqual([(f.code, f.key) for f in fs], [("ORDER_LIMIT", "t")])

    def test_exit_symbol_and_qty_mismatch(self):
        p = pos("T1")
        xs = {"position_trade_id": "T1", "tradingsymbol": "OTHER", "status": "EXIT_WORKING", "qty": 150, "fills": []}
        self.assertEqual(codes(C.check_mismatch(C.CircuitConfig(), NOW, [p], [], [xs])),
                         ["EXIT_QTY_EXCEEDS_POSITION", "EXIT_SYMBOL_MISMATCH"])


class StateMachine7(unittest.TestCase):
    cfg = C.CircuitConfig(block_clear_sec=30, warn_clear_sec=300)
    K = [C.Finding("CONSECUTIVE_LOSSES", C.SEV_CRITICAL)]
    E = [C.Finding("DAILY_LOSS_CAP", C.SEV_EMERGENCY)]

    def test_halt_reconcile_then_halted_or_locked(self):
        st, _ = C.advance(C.BreakerState(), self.K, NOW, self.cfg)
        self.assertEqual((st.state, st.origin), (C.TRADING_HALTED, C.TRADING_HALTED))
        st2, ev = C.progress(st, NOW + 1, None)
        self.assertEqual((st2.state, [e["event"] for e in ev]), (C.RECONCILING, ["RECONCILING"]))
        ok, ev = C.progress(st2, NOW + 2, True)
        self.assertEqual((ok.state, ev[0]["event"]), (C.TRADING_HALTED, "RECONCILED"))
        bad, ev = C.progress(st2, NOW + 2, False, "UNEXPECTED_BROKER_POSITION:X")
        self.assertEqual((bad.state, ev[0]["reason"]), (C.LOCKED, "UNEXPECTED_BROKER_POSITION:X"))
        later, _ = C.progress(ok, NOW + 3, False, "drift")                 # a later failed reconciliation
        self.assertEqual(later.state, C.LOCKED)
        self.assertEqual(C.progress(ok, NOW + 3, True)[0], ok)              # quiet while clean

    def test_emergency_waits_for_policy_then_locks(self):
        st, ev = C.advance(C.BreakerState(), self.E, NOW, self.cfg)
        self.assertEqual((st.state, ev[0]["state"]), (C.EMERGENCY_STOP, C.EMERGENCY_STOP))
        self.assertTrue(C.should_emergency_exit(st))
        self.assertEqual(C.progress(st, NOW, True)[0].state, C.EMERGENCY_STOP)    # policy not applied yet
        st = replace(st, emergency_handled=True)
        st, _ = C.progress(st, NOW + 1, True)
        self.assertEqual(st.state, C.LOCKED)                                  # critical: authorisation required

    def test_escalation_from_halt_and_lock(self):
        st, _ = C.advance(C.BreakerState(), self.K, NOW, self.cfg)
        st = replace(st, state=C.LOCKED)
        st2, ev = C.advance(st, self.E, NOW + 1, self.cfg)
        self.assertEqual((st2.state, ev[0]["event"], st2.emergency_handled), (C.EMERGENCY_STOP, "ESCALATED", False))
        st3, ev = C.advance(replace(st2, emergency_handled=True, state=C.LOCKED), self.E, NOW + 2, self.cfg)
        self.assertEqual((st3.state, ev), (C.LOCKED, []))                    # same severity: no loop

    def test_warning_entry_block_is_not_latched(self):
        b = [C.Finding("STALE_FEED", C.SEV_WARNING, block=True)]
        st, ev = C.advance(C.BreakerState(), b, NOW, self.cfg)
        self.assertEqual((st.state, st.entry_block, [e["event"] for e in ev]), (C.WARNING, True, ["WARNING", "ENTRY_BLOCK"]))
        self.assertTrue(C.blocks_entries(st.state, st.entry_block))
        st, ev = C.advance(st, [], NOW + 10_000, self.cfg)
        self.assertTrue(st.entry_block)                                       # must stay healthy block_clear_sec
        st, ev = C.advance(st, [], NOW + 31_000, self.cfg)
        self.assertEqual((st.state, st.entry_block, ev[0]["event"]), (C.WARNING, False, "ENTRY_UNBLOCK"))
        st, ev = C.advance(st, [], NOW + 301_000, self.cfg)
        self.assertEqual(st.state, C.ARMED)

    def test_manual_kill_records_who_when_why(self):
        st, ev = C.manual_kill(C.BreakerState(), "asha", "feed looks wrong", NOW)
        self.assertEqual((st.state, st.severity, dict(st.manual)), (C.EMERGENCY_STOP, C.SEV_EMERGENCY,
                         {"who": "asha", "why": "feed looks wrong", "ts_ms": str(NOW)}))
        self.assertEqual((ev["event"], ev["who"]), ("MANUAL_KILL", "asha"))
        self.assertEqual(C.BreakerState.from_dict(json.loads(json.dumps(st.to_dict()))), st)    # persisted

    def test_recovery_authorisation(self):
        halted, _ = C.advance(C.BreakerState(), self.K, NOW, self.cfg)
        for who, why, err in (("", "x", "WHO_REQUIRED"), ("ops", "", "WHY_REQUIRED")):
            st, ev = C.request_recovery(halted, who, why, NOW, self.cfg)
            self.assertEqual((st, ev["error"]), (halted, err))
        st, ev = C.request_recovery(halted, "bob", "x", NOW, replace(self.cfg, operators=("asha",)))
        self.assertEqual(ev["error"], "OPERATOR_NOT_AUTHORISED")
        st, ev = C.request_recovery(C.BreakerState(), "asha", "x", NOW, self.cfg)
        self.assertEqual(ev["error"], "NOT_RECOVERABLE_FROM_ARMED")
        em, _ = C.advance(C.BreakerState(), self.E, NOW, self.cfg)
        self.assertEqual(C.request_recovery(em, "asha", "x", NOW, self.cfg)[1]["event"], "RECOVERY_REFUSED")
        st, ev = C.request_recovery(halted, "Asha", "broker flat", NOW, replace(self.cfg, operators=("asha",)))
        self.assertEqual((st.state, ev["event"], dict(st.recovery)["who"]), (C.RECOVERY_CHECK, "RECOVERY_REQUESTED", "Asha"))

    def checks(self, **kw):
        a = dict(pending_orders=0, recon_ok=True, recon_detail="", feed_ok=True, feed_detail="", broker_ok=True,
                 basis_pnl=-100.0, entries_today=1, engines_ok=True, engines_detail="", active_critical=[])
        a.update(kw)
        return C.recovery_checks(C.CircuitConfig(), **a)

    def test_recovery_checks_pass_and_fail(self):
        halted, _ = C.advance(C.BreakerState(), self.K, NOW, self.cfg)
        rc, _ = C.request_recovery(halted, "asha", "reviewed", NOW, self.cfg)
        ok, ev = C.evaluate_recovery(rc, self.checks(), NOW + 1)
        self.assertEqual((ok.state, ev["event"], ev["who"], ev["why"], ok.reset_ms), (C.ARMED, "RESET", "asha", "reviewed", NOW + 1))
        for kw, name in ((dict(pending_orders=1), "orders"), (dict(recon_ok=None), "positions"),
                         (dict(feed_ok=False), "data_freshness"), (dict(broker_ok=False), "broker_connectivity"),
                         (dict(basis_pnl=-4500.0), "risk_budget"), (dict(entries_today=5), "entries_budget"),
                         (dict(engines_ok=False), "engine_health"), (dict(active_critical=["X"]), "no_critical_findings")):
            bad, ev = C.evaluate_recovery(rc, self.checks(**kw), NOW + 1)
            self.assertEqual((bad.state, ev["failed"]), (C.LOCKED, name))

    def test_critical_finding_during_recovery_locks(self):
        st = replace(C.BreakerState(C.RECOVERY_CHECK, severity=""), recovery=(("who", "a"),))
        st2, ev = C.advance(st, self.K, NOW, self.cfg)
        self.assertEqual((st2.state, ev[0]["event"]), (C.LOCKED, "RECOVERY_FAILED"))

    def test_legacy_tripped_documents(self):
        self.assertEqual(C.BreakerState.from_dict({"state": "TRIPPED", "severity": "CRITICAL"}).state, C.TRADING_HALTED)
        self.assertEqual(C.BreakerState.from_dict({"state": "TRIPPED", "severity": "EMERGENCY"}).state, C.EMERGENCY_STOP)
        self.assertEqual(C.BreakerState.from_dict({"state": "TRIPPED", "severity": "EMERGENCY",
                                                   "emergency_handled": True}).state, C.LOCKED)
        for s in C.HALT_STATES:
            self.assertEqual(C.legacy_state(s), C.TRIPPED)
        self.assertEqual((C.legacy_state(C.ARMED), C.legacy_state(C.WARNING)), (C.ARMED, C.WARNING))
        self.assertEqual(len(C.STATES), 7)

    def test_emergency_action_and_trade_targets(self):
        exit_cfg, alert_cfg = C.CircuitConfig(), C.CircuitConfig(critical_fault_response="alert")
        self.assertEqual((C.emergency_action(exit_cfg, True), C.emergency_action(alert_cfg, True),
                          C.emergency_action(alert_cfg, False)), ("EXIT", "ALERT", "EXIT"))
        fs = [C.Finding("TRADE_LOSS_CAP", C.SEV_CRITICAL, key="a"), C.Finding("TRADE_LOSS_CAP", C.SEV_WARNING, key="b"),
              C.Finding("TRADE_LOSS_CAP", C.SEV_EMERGENCY, key="c")]
        self.assertEqual(C.trade_exit_targets(fs, ["c"]), ["a"])

    def test_alerts(self):
        a = C.alert_for({"event": "MANUAL_KILL", "who": "asha", "why": "x"}, C.EMERGENCY_STOP, NOW)
        self.assertEqual((a["level"], a["code"], a["who"], a["message"]), ("URGENT", "MANUAL_KILL", "asha", "x"))
        self.assertIsNone(C.alert_for({"event": "SOMETHING"}, C.ARMED, NOW))
        self.assertEqual(C.alert_for({"event": "ESCALATED", "severity": "EMERGENCY"}, C.EMERGENCY_STOP, NOW)["level"], "URGENT")


class Faults(unittest.TestCase):
    cfg = C.CircuitConfig()

    def test_feed(self):
        fs = F.check_feed(self.cfg, NOW, {"eq": NOW - 5_000, "opt": NOW - 60_000, "dead": NOW - 400_000, "none": None}, True)
        self.assertEqual([(f.key, f.severity, f.block) for f in fs],
                         [("dead", C.SEV_CRITICAL, False), ("none", C.SEV_CRITICAL, False), ("opt", C.SEV_WARNING, True)])
        self.assertEqual(F.check_feed(self.cfg, NOW, {"opt": None}, False), [])

    def test_prices(self):
        ticks = [{"tradingsymbol": "A", "ltp": "nan", "bid": "1", "ask": "2"}, {"tradingsymbol": "B", "ltp": "-1"},
                 {"tradingsymbol": "C", "ltp": "5", "bid": "6", "ask": "5"}, {"tradingsymbol": "D", "ltp": "5", "bid": "", "ask": ""},
                 {"tradingsymbol": "E", "ltp": "inf"}]
        fs = F.check_prices(ticks, [])
        self.assertEqual((fs[0].code, fs[0].block, fs[0].detail.count(";")), ("INVALID_PRICE", True, 2))
        self.assertEqual((fs[1].code, fs[1].block, fs[1].detail), ("CROSSED_BOOK", False, "C:bid=6>ask=5"))
        self.assertEqual(F.check_prices([{"ltp": "5", "bid": "4.9", "ask": "5.1"}], []), [])
        bad = F.check_prices([], [pos(last=float("nan")), pos("b", qty=-50), pos("c")])
        self.assertEqual([(f.code, f.key) for f in bad], [("INVALID_POSITION_DATA", "T1"), ("INVALID_POSITION_DATA", "b")])

    def test_clock(self):
        fs = F.check_clock(self.cfg, NOW, NOW - 10_000, [])
        self.assertEqual((fs[0].code, fs[0].key, fs[0].block), ("CLOCK_SKEW", "redis", True))
        self.assertEqual(F.check_clock(self.cfg, NOW, NOW - 1000, []), [])
        ticks = [{"token": "1", "ts_recv": NOW, "ts_exch": NOW + 20_000}]
        self.assertEqual(codes(F.check_clock(self.cfg, NOW, None, ticks)), ["CLOCK_SKEW"])
        ticks = [{"token": "1", "ts_recv": NOW, "ts_exch": NOW}, {"token": "1", "ts_recv": NOW, "ts_exch": NOW - 5000}]
        self.assertEqual(codes(F.check_clock(self.cfg, NOW, None, ticks)), ["OUT_OF_ORDER_TS"])
        self.assertEqual(F.check_clock(self.cfg, NOW, None, [{"ts_recv": NOW, "ts_exch": (NOW // 1000)}]), [])   # seconds ok

    def test_lots(self):
        self.assertIsNone(F.lot_violation(150, 50))
        self.assertIn("multiple", F.lot_violation(120, 50))
        self.assertIsNotNone(F.lot_violation(0, 50))
        fs = F.check_lots([pos(qty=125)], [{"event": "ORDER_PLACED", "tradingsymbol": "S", "qty": "70", "trade_id": "z"},
                                          {"tradingsymbol": "U", "qty": "70"}], {"S": 50})
        self.assertEqual([(f.code, f.key, f.severity) for f in fs],
                         [("LOT_SIZE_VIOLATION", "T1", C.SEV_CRITICAL), ("LOT_SIZE_VIOLATION", "z", C.SEV_CRITICAL)])

    def test_exit_engine(self):
        ps = [pos("old"), pos("new", entry_ts_ms=NOW - 10_000), pos("fresh")]
        fs = F.check_exit_engine(self.cfg, NOW, ps, {"fresh": NOW - 5_000}, True)
        self.assertEqual([(f.code, f.key) for f in fs], [("EXIT_ENGINE_STOPPED", "old")])
        self.assertEqual(F.check_exit_engine(self.cfg, NOW, ps, {}, False), [])
        self.assertIn("EXIT_ENGINE_STOPPED", C.CRITICAL_FAULT_CODES)

    def test_duplicates(self):
        ev = [{"event": "COMMAND", "trade_id": "a"}, {"event": "COMMAND", "trade_id": "a"},
              {"event": "ORDER_PLACED", "order_id": "o1"}, {"event": "ORDER_PLACED", "order_id": "o1"},
              {"event": "ORDER_PLACED", "order_id": "o2"}]
        xs = [{"position_trade_id": "p", "exit_id": "x1", "status": "EXIT_WORKING"},
              {"position_trade_id": "p", "exit_id": "x2", "status": "EXIT_WORKING"},
              {"position_trade_id": "q", "exit_id": "x3", "status": "EXIT_FILLED"}]
        es = [{"trade_id": "t1", "command": {"source_id": "s1"}}, {"trade_id": "t2", "command": {"source_id": "s1"}},
              {"trade_id": "t3", "command": {"source_id": "s2"}}]
        fs = F.check_duplicates(ev, xs, es)
        self.assertEqual(sorted((f.code, f.key, f.severity) for f in fs), [
            ("DUPLICATE_COMMAND", "a", C.SEV_WARNING), ("DUPLICATE_COMMAND", "o1", C.SEV_CRITICAL),
            ("DUPLICATE_COMMAND", "s1", C.SEV_CRITICAL), ("DUPLICATE_EXIT", "p", C.SEV_CRITICAL)])


def bo(oid, tsym, side="BUY", qty=50, filled=50, status="COMPLETE"):
    return R.BrokerOrder(oid, "B" + oid, tsym, side, qty, filled, status)


def ex_state(tid, tsym, oid, units=50, status="FILLED", fin=NOW - 600_000, working=False):
    return {"trade_id": tid, "status": status, "finished_ms": fin, "command": {"tradingsymbol": tsym, "lot_size": 50},
            "orders": [{"order_id": oid, "side": "BUY", "qty": 50}], "fills": [[10, units, fin, oid]] if units else [],
            "working": {"order_id": oid} if working else None}


class Reconcile(unittest.TestCase):
    cfg = C.CircuitConfig()

    def run_(self, positions, states, broker_orders, broker_pos, closed=(), exits=()):
        snap = R.BrokerSnapshot(True, "stub", tuple(broker_orders), broker_pos)
        return R.reconcile(self.cfg, NOW, positions, states, list(exits), snap, closed)

    def test_clean(self):
        p = pos("t1", qty=50, tradingsymbol="S1")
        res = self.run_([p], [ex_state("t1", "S1", "o1")], [bo("o1", "S1")], {"S1": 50})
        self.assertEqual((res.ok, res.findings, res.pending_orders), (True, (), 0))

    def test_entry_unconfirmed_and_position_missing(self):
        p = pos("t1", qty=50, tradingsymbol="S1")
        self.assertEqual(codes(self.run_([p], [], [], {}).findings), ["ENTRY_UNCONFIRMED"])
        res = self.run_([p], [ex_state("t1", "S1", "o1")], [bo("o1", "S1")], {})
        self.assertEqual((res.ok, codes(res.findings)), (False, ["BROKER_POSITION_MISSING"]))

    def test_unexpected_and_closed_but_held(self):
        res = self.run_([], [], [], {"S9": 50})
        self.assertEqual(codes(res.findings), ["UNEXPECTED_BROKER_POSITION"])
        res = self.run_([], [], [], {"S9": 50}, closed={"S9"})
        self.assertEqual(codes(res.findings), ["BROKER_HOLDS_CLOSED_POSITION"])
        self.assertIn("BROKER_HOLDS_CLOSED_POSITION", C.CRITICAL_FAULT_CODES)

    def test_qty_mismatch_short_and_grace(self):
        p = pos("t1", qty=100, tradingsymbol="S1")
        self.assertEqual(codes(self.run_([p], [], [bo("x", "S1", filled=50)], {"S1": 50}).findings),
                         ["POSITION_QTY_MISMATCH", "UNKNOWN_BROKER_ORDER"])
        self.assertEqual(codes(self.run_([], [], [], {"S1": -50}).findings), ["BROKER_SHORT_POSITION"])
        young = pos("t1", qty=50, tradingsymbol="S1", entry_ts_ms=NOW - 5_000)
        self.assertTrue(self.run_([young], [], [], {}).ok)                      # journal / broker catching up
        xs = {"position_trade_id": "t1", "tradingsymbol": "S1", "status": "EXIT_WORKING", "orders": [], "fills": []}
        self.assertTrue(self.run_([p], [], [], {"S1": 50}, exits=[xs]).ok)       # exit working: broker moves first

    def test_order_level(self):
        p = pos("t1", qty=50, tradingsymbol="S1")
        res = self.run_([p], [ex_state("t1", "S1", "o1", units=50)], [bo("o1", "S1", filled=40)], {"S1": 50})
        self.assertEqual(codes(res.findings), ["FILL_MISMATCH"])
        st = ex_state("t1", "S1", "o1", units=0, status="WORKING", fin=0, working=True)
        res = self.run_([], [st], [], {})
        self.assertEqual((res.ok, codes(res.findings), res.pending_orders), (True, ["ORDER_NOT_AT_BROKER"], 1))
        res = self.run_([], [st], [bo("o1", "S1", filled=0, status="OPEN")], {})
        self.assertEqual((res.ok, res.pending_orders), (True, 1))

    def test_broker_unavailable(self):
        res = R.reconcile(self.cfg, NOW, [], [], [], R.BrokerSnapshot(False, "angel", error="timeout"))
        self.assertEqual((res.ok, codes(res.findings)), (False, ["BROKER_UNAVAILABLE"]))

    def test_ledger_snapshot_is_consistent(self):
        p = pos("t1", qty=50, tradingsymbol="S1")
        st = ex_state("t1", "S1", "o1")
        snap = R.ledger_snapshot([p], [st], [])
        self.assertEqual((snap.authoritative, snap.positions, snap.orders[0].status), (False, {"S1": 50.0}, "COMPLETE"))
        self.assertTrue(R.reconcile(self.cfg, NOW, [p], [st], [], snap).ok)

    def test_angel_view(self):
        class Api:
            def orderBook(self):
                return {"data": [{"orderid": "B1", "ordertag": "x" * 20, "tradingsymbol": "S1", "transactiontype": "BUY",
                                  "quantity": "50", "filledshares": "50", "status": "complete"}]}

            def position(self):
                return {"data": [{"tradingsymbol": "S1", "netqty": "50"}, {"tradingsymbol": "S2", "netqty": "0"}]}

        snap = R.AngelBrokerView(Api()).snapshot({"x" * 20: "ourid" + "x" * 20})
        self.assertEqual((snap.ok, snap.positions, snap.orders[0].order_id, snap.orders[0].status),
                         (True, {"S1": 50.0}, "ourid" + "x" * 20, "COMPLETE"))

        class Down:
            def orderBook(self):
                raise TimeoutError("read timed out")

        self.assertFalse(R.AngelBrokerView(Down()).snapshot({}).ok)

    def test_cancel_verification(self):
        working = ex_state("t1", "S1", "o1", units=0, status="WORKING", fin=0, working=True)
        fs, pend = R.verify_cancellations(self.cfg, NOW + 10_000, NOW, [working])
        self.assertEqual((fs, pend), ([], ["t1"]))                              # still inside the verify window
        fs, pend = R.verify_cancellations(self.cfg, NOW + 61_000, NOW, [working])
        self.assertEqual(codes(fs), ["CANCEL_UNCONFIRMED"])
        snap = R.BrokerSnapshot(True, "stub", (bo("o9", "S1", filled=0, status="OPEN"),), {})
        fs, pend = R.verify_cancellations(self.cfg, NOW + 61_000, NOW, [], snap)  # broker says still open
        self.assertEqual(pend, ["Bo9"])
        self.assertEqual(R.verify_cancellations(self.cfg, NOW + 61_000, 0, [working]), ([], []))


class RunnerV2(unittest.TestCase):
    CFG = C.CircuitConfig(heartbeat_max_age_sec=60, pnl_jump=10 ** 9, max_open_risk=10 ** 9,
                          max_capital_deployed=10 ** 9, max_correlated_loss=0)

    def setUp(self):
        self._saved = (rcb.FEED_STREAMS, rcb.EXIT_ENGINE_PREFIX, rcb.HEARTBEAT_KEYS, rcb.MARKET_HOURS_ONLY)
        rcb.FEED_STREAMS, rcb.EXIT_ENGINE_PREFIX, rcb.HEARTBEAT_KEYS, rcb.MARKET_HOURS_ONLY = [], "", [], True

    def tearDown(self):
        rcb.FEED_STREAMS, rcb.EXIT_ENGINE_PREFIX, rcb.HEARTBEAT_KEYS, rcb.MARKET_HOURS_ONLY = self._saved

    def mk(self, r, **kw):
        kw.setdefault("cfg", self.CFG)
        return rcb.CircuitRunner(r, kw.pop("cfg"), exec_mode="paper", sectors={}, **kw)

    def events(self, r):
        return [f["event"] for _, f in r.streams.get(rcb.EVENTS_STREAM, [])]

    def test_dashboard_kill_latches_and_records_who(self):
        r = FakeRedis()
        ok, _ = CD.request_kill(r, "asha", "feed frozen", NOW)
        self.assertTrue(ok)
        self.assertEqual(r.get(rcb.KILL_SWITCH_KEY), "1")                      # blocked before the breaker runs
        st = self.mk(r).tick(NOW)
        self.assertEqual(st.state, C.LOCKED)                                   # EMERGENCY_STOP -> reconcile -> LOCKED
        self.assertEqual(dict(st.manual)["who"], "asha")
        self.assertEqual(self.events(r)[:3], ["MANUAL_KILL", "RECONCILING", "LOCKED"])
        self.assertIn("MANUAL_KILL", [f["code"] for _, f in r.streams[rcb.ALERTS_STREAM]])
        self.assertEqual(self.mk(r).recover(NOW + 1).state, C.LOCKED)          # restart keeps it
        self.assertEqual(self.mk(r).tick(NOW + 5000).state, C.LOCKED)          # command applied once
        self.assertEqual(r.get(rcb.KILL_SWITCH_KEY), "1")
        self.assertFalse(CD.request_kill(r, "", "x", NOW)[0])

    def test_authorised_recovery_from_dashboard(self):
        r = FakeRedis()
        CD.request_kill(r, "asha", "drill", NOW)
        rn = self.mk(r)
        rn.tick(NOW)
        with mock.patch.dict(os.environ, {"CB_RESET_PIN": "4321"}):
            self.assertEqual(CD.request_recovery(r, "asha", "drill over", "0000", NOW), (False, "PIN_INVALID"))
            self.assertEqual(CD.request_recovery(r, "", "x", "4321", NOW)[1], "WHO_REQUIRED")
            self.assertTrue(CD.request_recovery(r, "asha", "drill over", "4321", NOW + 1000)[0])
        st = rn.tick(NOW + 1000)
        self.assertEqual(st.state, C.ARMED)
        self.assertIsNone(r.get(rcb.KILL_SWITCH_KEY))                           # the kill it set is released
        reset = [f for _, f in r.streams[rcb.EVENTS_STREAM] if f["event"] == "RESET"][0]
        self.assertEqual((reset["who"], reset["why"]), ("asha", "drill over"))
        self.assertNotIn("4321", json.dumps(r.streams))                          # PIN never written
        ov = CD.circuit_overview(r)
        self.assertEqual((ov["state"], ov["blocks_entries"], ov["kill_switch"]["on"]), ("ARMED", False, False))

    def test_recovery_fails_while_daily_cap_breached(self):
        r = FakeRedis()
        r.set(f"md:journal:daily:{rcb.ist_date(NOW)}", json.dumps({"realized_pnl": -4600}))
        rn = self.mk(r)
        self.assertEqual(rn.tick(NOW).state, C.LOCKED)
        st = rn.manual_reset(NOW + 1000, "asha", "want to trade")
        self.assertEqual(st.state, C.LOCKED)
        latest = json.loads(r.get(rcb.LATEST_KEY))
        failed = {c["name"] for c in latest["recovery_checks"] if not c["ok"]}
        self.assertTrue({"risk_budget", "no_critical_findings"} <= failed)
        self.assertEqual(r.get(rcb.KILL_SWITCH_KEY), "1")

    def test_consecutive_losses_halt_then_reset_restarts_count(self):
        r = FakeRedis()
        for i, tid in enumerate("abc", 1):
            r.set(f"md:journal:closed:{tid}", json.dumps({"trade_id": tid, "pnl": -100, "exit_ts_ms": NOW - 10_000 + i,
                                                         "entry_ts_ms": NOW - 20_000, "tradingsymbol": tid}))
        rn = self.mk(r)
        st = rn.tick(NOW)
        self.assertEqual((st.state, st.reason), (C.TRADING_HALTED, "CONSECUTIVE_LOSSES"))
        st = rn.manual_reset(NOW + 1000, "asha", "reviewed the three losses")
        self.assertEqual(st.state, C.ARMED)
        self.assertEqual(json.loads(r.get(rcb.LATEST_KEY))["session"]["loss_streak"], 0)

    def test_stub_broker_mismatch_locks(self):
        r = FakeRedis()
        broker = R.StubBroker(positions={"NIFTYXCE": 75})                      # broker holds what we never bought
        st = self.mk(r, broker_view=broker).tick(NOW)
        self.assertEqual(st.state, C.LOCKED)
        self.assertIn("UNEXPECTED_BROKER_POSITION", st.reason)
        broker.positions = {}
        st = self.mk(r, broker_view=broker).manual_reset(NOW + 1000, "asha", "closed it manually at the broker")
        self.assertEqual(st.state, C.ARMED)

    def test_broker_outage_blocks(self):
        r = FakeRedis()
        st = self.mk(r, broker_view=R.StubBroker(fail=True)).tick(NOW)
        self.assertTrue(C.is_halted(st.state))
        self.assertIn("BROKER_UNAVAILABLE", st.reason)

    def test_stale_feed_blocks_without_latching(self):
        rcb.FEED_STREAMS = ["md:ticks:eq"]
        r = FakeRedis()
        r.streams["md:ticks:eq"] = [(f"{NOW - 60_000}-0", {"symbol": "A", "ltp": "10"})]
        rn = self.mk(r, cfg=replace(self.CFG, block_clear_sec=0))
        st = rn.tick(NOW)
        self.assertEqual((st.state, st.entry_block, r.get(rcb.KILL_SWITCH_KEY)), (C.WARNING, True, "1"))
        r.streams["md:ticks:eq"].append((f"{NOW + 1000}-0", {"symbol": "A", "ltp": "10"}))
        st = rn.tick(NOW + 2000)
        self.assertEqual((st.state, st.entry_block, r.get(rcb.KILL_SWITCH_KEY)), (C.WARNING, False, None))

    def test_exit_engine_down_with_alert_policy_still_exits(self):
        rcb.EXIT_ENGINE_PREFIX = "md:tsl:state:"
        r = FakeRedis()
        put_pos(r, "A", last=100)
        cfg = replace(self.CFG, critical_fault_response="alert")
        later = NOW + 7_200_000                                                 # 15:30 IST, position never managed
        st = self.mk(r, cfg=cfg, emergency_exit=True).tick(later)
        self.assertEqual(st.state, C.LOCKED)
        self.assertIn("EMERGENCY_EXIT_PUBLISHED", self.events(r))               # no unmanaged position under alert
        self.assertEqual([f["trade_id"] for _, f in r.streams[rcb.EXIT_REQ_STREAM]], ["A"])
        r2 = FakeRedis()
        put_pos(r2, "A", last=100)
        r2.set("md:tsl:state:A", json.dumps({"trade_id": "A", "updated_ms": later - 5000}))
        self.assertFalse(C.is_halted(self.mk(r2, cfg=cfg).tick(later).state))   # engine alive: no halt

    def test_trade_loss_cap_targets_one_position(self):
        r = FakeRedis()
        put_pos(r, "A", last=84)                                              # -1600 gross > 1500 cap
        put_pos(r, "B", last=100)
        self.mk(r, emergency_exit=True).tick(NOW)
        reqs = [f for _, f in r.streams[rcb.EXIT_REQ_STREAM]]
        self.assertEqual([q["trade_id"] for q in reqs], ["A"])
        self.mk(r, emergency_exit=True).tick(NOW + 5000)
        self.assertEqual(len(r.streams[rcb.EXIT_REQ_STREAM]), 1)              # once per trade

    def test_alert_policy_on_manual_kill(self):
        r = FakeRedis()
        put_pos(r, "A", last=100)
        CD.request_kill(r, "asha", "check", NOW)
        self.mk(r, cfg=replace(self.CFG, critical_fault_response="alert"), emergency_exit=True).tick(NOW)
        self.assertIn("OPERATOR_INTERVENTION", self.events(r))
        self.assertNotIn(rcb.EXIT_REQ_STREAM, r.streams)

    def test_cancel_unconfirmed_alert(self):
        r = FakeRedis()
        r.set("md:exec:state:W1", json.dumps(ex_state("W1", "S1", "o1", units=0, status="WORKING", fin=0, working=True)
                                             | {"received_ms": NOW}))
        CD.request_kill(r, "asha", "stop", NOW)
        rn = self.mk(r)
        rn.tick(NOW)
        rn.tick(NOW + 61_000)
        self.assertIn("CANCEL_UNCONFIRMED", self.events(r))
        rn.tick(NOW + 66_000)
        self.assertEqual(self.events(r).count("CANCEL_UNCONFIRMED"), 1)         # alerted once per pending set

    def test_net_pnl_and_caps_in_latest(self):
        r = FakeRedis()
        put_pos(r, "A", last=100)
        self.mk(r).tick(NOW)
        latest = json.loads(r.get(rcb.LATEST_KEY))
        self.assertLess(latest["pnl_net"]["total"], 0)                         # charges of a flat position
        self.assertEqual(latest["pnl"], 0.0)                                   # gross kept for the PnL-jump check
        self.assertEqual(latest["caps"]["daily_loss_cap"], 4500.0)
        # SL 1 on a 100 premium x 100 = 9,900 at risk > the 4,500 still available today: entries blocked, not latched
        self.assertEqual((latest["state"], latest["legacy_state"], latest["blocks_entries"]), ("WARNING", "WARNING", True))
        self.assertEqual([f["code"] for f in latest["findings"]], ["OPEN_RISK_EXCEEDS_BUDGET"])


_SAVED_RISK_KEY = []


def setUpModule():  # these tests cover other checks: no ICARE heartbeat in their fake Redis
    _SAVED_RISK_KEY.append(rcb.RISK_HEARTBEAT_KEY)
    rcb.RISK_HEARTBEAT_KEY = ""          # the risk-engine check has its own tests (test_circuit_startup_grace)


def tearDownModule():
    rcb.RISK_HEARTBEAT_KEY = _SAVED_RISK_KEY.pop()

if __name__ == "__main__":
    unittest.main()


class OrderLotsCapTest(unittest.TestCase):
    def test_tightest_limit_wins_and_zero_means_off(self):
        from dataclasses import replace as _r
        from app.circuit_breaker import CircuitConfig, order_lots_cap
        cfg = _r(CircuitConfig(), max_order_lots=10, max_order_qty=0.0, max_order_value=100000.0)
        self.assertEqual(order_lots_cap(cfg, 100.0, 250), 4)        # 100000 // 25000
        self.assertEqual(order_lots_cap(_r(cfg, max_order_value=0.0), 100.0, 250), 10)
        self.assertEqual(order_lots_cap(_r(cfg, max_order_qty=500.0), 10.0, 250), 2)
        self.assertEqual(order_lots_cap(cfg, 500.0, 250), 0)         # one lot already over value -> block
        self.assertIsNone(order_lots_cap(_r(cfg, max_order_lots=0, max_order_value=0.0), 100.0, 250))


class EngineOrderCapTest(unittest.TestCase):
    """The executor clips each slice to the breaker's per-order caps BEFORE placing (not caught afterwards)."""

    def _run(self, cap_cfg):
        from dataclasses import replace as _r
        from app.circuit_breaker import CircuitConfig
        from app.order_executor import engine
        from app.order_executor.command import Context
        from tests.test_order_executor import LOT, cmd, q, simulate
        old = engine._CB_CFG
        engine._CB_CFG = _r(CircuitConfig(), **cap_cfg)
        try:
            book = [(0, lambda now: q(now, 100.45, 100.50, levels=[(100.50, 4 * LOT)]))]
            rich = Context(hhmm="10:15", available_margin=10_000_000.0)
            st, actions = simulate(engine.new_state(cmd(), 0), book, ctx_at=lambda now: rich, until_ms=300)
        finally:
            engine._CB_CFG = old
        return st, [a["lots"] for a in actions if a["type"] == "PLACE"]

    def test_slice_clipped_to_lot_cap(self):
        _st, places = self._run(dict(max_order_lots=1, max_order_qty=0.0, max_order_value=0.0))
        self.assertTrue(places)
        self.assertTrue(all(n == 1 for n in places))

    def test_one_lot_over_value_cap_blocks(self):
        st, places = self._run(dict(max_order_lots=0, max_order_qty=0.0, max_order_value=1.0))
        self.assertEqual(places, [])
        self.assertEqual(st.block_reason, "ORDER_LIMIT")
