"""Tests for the Exit Order Module (spec "16. Exit Order Module") — app/exit_decision.py + wiring."""

from __future__ import annotations

import json
import unittest
from dataclasses import replace
from unittest import mock

import run_exit_engine as rxe
import run_trade_journal as rtj
from app.exit_decision import (
    DATA_STALE,
    DISABLED,
    EXHAUSTION,
    EXIT,
    FIXED_STOP,
    FLOW_OI,
    GREEKS,
    NONE,
    SPREAD,
    TRAILING_STOP,
    WARNING,
    ExitInputs,
    ExitPolicy,
    ExitState,
    aggregate,
    build_command,
    evaluate,
    exhaustion,
    fib_price,
    fib_reason,
    fib_retracement_levels,
    fibonacci,
    flow_oi,
    greeks,
    journal_exit_decision,
    journal_fields,
    mark_emitted,
    new_state,
    should_emit,
    spread,
    spread_pct,
    theta_burden_pct,
    trailing_stop,
)
from app.trade_journal import PaperPosition
from tests.test_order_executor_runner import T0, FakeRedis

FIB = fib_reason(0.236)
P = ExitPolicy()


def pos(entry=100.0, sl=92.0, side="CE", high=None, qty=150.0, **kw) -> PaperPosition:
    d = dict(trade_id="OR-1", symbol="NIFTY", tradingsymbol="NIFTY26OCT25000CE", side=side, strike=25000.0,
             lots=2, lot_size=75.0, qty=qty, entry_premium=entry, entry_ts_ms=T0 - 600_000, sl_premium=sl,
             target_premium=1e9, time_stop_ms=T0 + 3_600_000, entry_spot=25000.0, context={},
             last_premium=entry, max_premium=high or entry, min_premium=entry, orig_qty=qty)
    d.update(kw)
    return PaperPosition(**d)


def inp(now=T0, bid=None, ask=None, **kw) -> ExitInputs:
    if bid is not None and ask is None:
        ask = round(bid + 0.1, 2)
    return ExitInputs(now_ms=now, bid=bid, ask=ask, **kw)


def st_for(p, **kw) -> ExitState:
    return replace(new_state(p), **kw)


class FibonacciTest(unittest.TestCase):
    def test_spec_table(self):
        lv = fib_retracement_levels(100.0, 150.0)
        self.assertEqual(lv, {"1.000": 100.0, "0.786": 110.7, "0.618": 119.1, "0.500": 125.0,
                              "0.382": 130.9, "0.236": 138.2, "0.000": 150.0})
        self.assertEqual(fib_price(100.0, 150.0, 0.236), 138.2)
        self.assertEqual((FIB, fib_reason(0.382)), ("FIBONACCI_0236_BREACH", "FIBONACCI_0382_BREACH"))

    def test_exit_below_level_needs_confirm_ticks(self):
        p = pos(high=150.0)
        st = st_for(p)
        s, n = fibonacci(p, st, inp(bid=138.0), P)
        self.assertEqual((s.status, s.price, n), (WARNING, 138.2, 1))          # one tick: not yet
        s, n = fibonacci(p, replace(st, fib_breach_n=n), inp(bid=138.0), P)
        self.assertEqual((s.status, n), (EXIT, 2))

    def test_at_level_is_not_below(self):
        p = pos(high=150.0)
        s, n = fibonacci(p, st_for(p), inp(bid=138.2), P)
        self.assertEqual((s.status, n), (NONE, 0))

    def test_bad_tick_then_recovery_resets(self):
        p = pos(high=150.0)
        _s, n = fibonacci(p, st_for(p), inp(bid=120.0), P)                    # isolated bad print
        s, n = fibonacci(p, st_for(p, fib_breach_n=n), inp(bid=145.0), P)
        self.assertEqual((s.status, n), (NONE, 0))

    def test_stale_tick_neither_counts_nor_resets(self):
        p = pos(high=150.0)
        s, n = fibonacci(p, st_for(p, fib_breach_n=1), inp(), P)
        self.assertEqual((s.status, n), (DISABLED, 1))

    def test_unarmed_below_min_gain_and_level_configurable(self):
        p = pos(high=103.0)                                                    # +3 % < 5 % arming
        s, _n = fibonacci(p, st_for(p), inp(bid=101.0), P)
        self.assertEqual(s.status, NONE)
        s, _n = fibonacci(p, st_for(p), inp(bid=101.0), replace(P, fib_min_gain_pct=0.0, fib_confirm_ticks=1))
        self.assertEqual(s.status, EXIT)
        p = pos(high=150.0)
        s, _n = fibonacci(p, st_for(p), inp(bid=131.0), replace(P, fib_level=0.382, fib_confirm_ticks=1))
        self.assertEqual((s.reason, s.price, s.status), ("FIBONACCI_0382_BREACH", 130.9, NONE))

    def test_level_follows_new_high(self):
        p = pos(high=150.0)
        st, dec = evaluate(p, None, inp(bid=160.0), P)
        self.assertEqual((st.high, dec.fib_price), (160.0, round(160 - 60 * 0.236, 4)))
        st, dec = evaluate(p, st, inp(bid=150.0), P)                          # never lowered
        self.assertEqual(st.high, 160.0)


class StopsTest(unittest.TestCase):
    def test_fixed_stop_spec_example(self):
        # entry 100, 8 % -> SL 92, read from Risk Management (the position)
        p = pos(sl=100 * (1 - 0.08))
        _st, dec = evaluate(p, None, inp(bid=92.0), P)
        self.assertTrue(dec.should_exit)
        self.assertEqual((dec.primary_reason, dec.urgency, dec.fixed_stop), (FIXED_STOP, "HIGH", 92.0))

    def test_tsl_engine_hit_exits_without_confirmation(self):
        p = pos(high=150.0)
        engine = dict(tsl_stop=138.0, tsl_activated=True, tsl_status="ACTIVE", tsl_highest=150.0, tsl_pct=8.0)
        s = trailing_stop(p, st_for(p), inp(bid=137.5, **engine), P)
        self.assertEqual((s.status, s.price), (EXIT, 138.0))
        s = trailing_stop(p, st_for(p), inp(bid=137.5, **engine), replace(P, tsl_confirm=True))
        self.assertEqual(s.status, WARNING)                                     # opt-in confirmation
        s = trailing_stop(p, st_for(p), inp(bid=140.0, **dict(engine, tsl_status="EXIT")), P)
        self.assertEqual(s.status, EXIT)                                        # engine's own exit

    def test_tsl_fallback_when_engine_down(self):
        p = pos(high=150.0)
        s = trailing_stop(p, st_for(p), inp(bid=141.5), P)
        self.assertEqual((s.status, s.price, s.detail["source"]), (NONE, 141.0, "FALLBACK"))   # 150 x 0.94
        self.assertEqual(trailing_stop(p, st_for(p), inp(bid=141.0), P).status, EXIT)
        self.assertIsNone(trailing_stop(pos(high=104.0), st_for(pos(high=104.0)), inp(bid=103), P).price)
        off = replace(P, trail_fallback_pct=0.0)
        self.assertEqual(trailing_stop(p, st_for(p), inp(bid=120.0), off).status, NONE)

    def test_effective_stop_is_the_higher(self):
        p = pos(high=150.0)
        _st, dec = evaluate(p, None, inp(bid=145.0, tsl_stop=138.0, tsl_activated=True), P)
        self.assertEqual((dec.fixed_stop, dec.trailing_stop, dec.effective_stop), (92.0, 138.0, 138.0))


class SpreadTest(unittest.TestCase):
    def setUp(self):
        self.p = pos(qty=150.0)
        self.st = st_for(self.p, entry_spread_pct=spread_pct(99.8, 100.2))

    def test_spec_example_spreads(self):
        self.assertEqual(round(spread_pct(99.8, 100.2), 2), 0.40)
        self.assertEqual(round(spread_pct(96.0, 97.0), 2), 1.04)   # spec rounds (1.00 / 96.5) to 1.03 %

    def test_persistent_widening_exits(self):
        q = dict(bid=96.0, ask=97.0, bid_qty=500.0)
        s, since, n = spread(self.p, self.st, inp(T0, **q), P)
        self.assertEqual((s.status, n), (WARNING, 1))                           # one quote never exits
        st = replace(self.st, spread_since_ms=since, spread_n=n)
        s, since, n = spread(self.p, st, inp(T0 + 5_000, **q), P)
        self.assertEqual(s.status, WARNING)                                     # 5 s < 10 s
        st = replace(st, spread_since_ms=since, spread_n=n)
        s, _since, _n = spread(self.p, st, inp(T0 + 10_000, **q), P)
        self.assertEqual((s.status, s.detail["execution_policy"]), (EXIT, "NORMAL"))

    def test_recovery_resets(self):
        st = replace(self.st, spread_since_ms=T0, spread_n=3)
        s, since, n = spread(self.p, st, inp(T0 + 20_000, bid=99.9, ask=100.1), P)
        self.assertEqual((s.status, since, n), (NONE, None, 0))

    def test_not_wide_vs_entry(self):
        st = replace(self.st, entry_spread_pct=0.8)                             # 1.04 < 2 x 0.8
        s, _since, _n = spread(self.p, st, inp(bid=96.0, ask=97.0), P)
        self.assertEqual(s.status, NONE)

    def test_bids_vanished_is_emergency(self):
        s, since, n = spread(self.p, self.st, inp(T0, ask=97.0, bids_vanished=True), P)
        self.assertEqual((s.status, s.detail["execution_policy"]), (WARNING, "EMERGENCY"))
        s, _since, _n = spread(self.p, replace(self.st, spread_since_ms=since, spread_n=n),
                               inp(T0 + 1000, ask=97.0, bids_vanished=True), P)
        self.assertEqual(s.status, EXIT)
        self.assertIn("BIDS_VANISHED", s.evidence)

    def test_optexit_and_thin_bid_are_severe(self):
        s, _since, _n = spread(self.p, replace(self.st, spread_n=1, spread_since_ms=T0),
                               inp(T0 + 1000, bid=99.9, ask=100.1, optexit_status="EXIT_NOW"), P)
        self.assertEqual((s.status, s.detail["execution_policy"]), (EXIT, "EMERGENCY"))
        s, _since, _n = spread(self.p, replace(self.st, spread_n=1, spread_since_ms=T0),
                               inp(T0 + 1000, bid=96.0, ask=97.0, bid_qty=75.0), P)
        self.assertIn("WIDE_AND_THIN", s.evidence)
        self.assertEqual(s.status, EXIT)

    def test_liquidity_red_is_severe(self):
        # first RED reading: flagged at once but never exits on a single tick
        s, since, n = spread(self.p, self.st, inp(T0, bid=99.9, ask=100.1, liquidity_band="RED"), P)
        self.assertEqual((s.status, s.detail["execution_policy"]), (WARNING, "EMERGENCY"))
        self.assertIn("LIQUIDITY_RED", s.evidence)
        # second RED reading -> exit, emergency execution
        s, _since, _n = spread(self.p, replace(self.st, spread_since_ms=since, spread_n=n),
                               inp(T0 + 1000, bid=99.9, ask=100.1, liquidity_band="red"), P)
        self.assertEqual((s.status, s.detail["execution_policy"]), (EXIT, "EMERGENCY"))
        self.assertEqual(s.detail["liquidity_band"], "RED")

    def test_other_liquidity_bands_not_severe(self):
        for band in ("GREEN", "YELLOW", "ORANGE", None):
            s, _since, _n = spread(self.p, replace(self.st, spread_n=1, spread_since_ms=T0),
                                   inp(T0 + 1000, bid=99.9, ask=100.1, liquidity_band=band), P)
            self.assertEqual(s.status, NONE, band)
            self.assertNotIn("LIQUIDITY_RED", s.evidence)

    def test_sharp_underlying_move_doubles_persistence(self):
        st = replace(self.st, spread_since_ms=T0, spread_n=1, last_spot=25000.0)
        s, _a, _b = spread(self.p, st, inp(T0 + 12_000, bid=96.0, ask=97.0, spot=25100.0), P)
        self.assertEqual(s.status, WARNING)                                     # 12 s < 2 x 10 s

    def test_stale_quote_disabled(self):
        s, _a, _b = spread(self.p, self.st, inp(), P)
        self.assertEqual(s.status, DISABLED)


class FlowOITest(unittest.TestCase):
    ADVERSE_CE = dict(contract_imbalance="BEARISH", und_flow_bias="DOWN", spot=24900.0,
                      strike_oi_buildup="SHORT_BUILDUP")

    def test_persistent_selling_plus_price_plus_oi_exits(self):
        p = pos()
        s, streak = flow_oi(p, st_for(p), inp(bid=99.0, **self.ADVERSE_CE), P)
        self.assertEqual((s.status, streak), (WARNING, 1))                      # not yet persistent
        s, streak = flow_oi(p, st_for(p, flow_streak=streak), inp(bid=99.0, **self.ADVERSE_CE), P)
        self.assertEqual(s.status, EXIT)
        self.assertIn("STRIKE_SHORT_BUILDUP", s.evidence)
        self.assertIn("UNDERLYING_AGAINST", s.evidence)

    def test_pressure_without_oi_is_only_a_warning(self):
        p = pos()
        kw = dict(self.ADVERSE_CE, strike_oi_buildup="LONG_BUILDUP")
        s, _ = flow_oi(p, st_for(p, flow_streak=5), inp(bid=99.0, **kw), P)
        self.assertEqual(s.status, WARNING)

    def test_put_mirror_and_oi_sources_kept_apart(self):
        p = pos(side="PE")
        kw = dict(und_flow_bias="UP", spot=25100.0, und_buildup="LONG_BUILDUP", und_buildup_source="FUTURES")
        s, _ = flow_oi(p, st_for(p, flow_streak=1), inp(bid=99.0, **kw), P)
        self.assertEqual(s.status, EXIT)
        self.assertIn("UNDERLYING_LONG_BUILDUP:FUTURES", s.evidence)
        self.assertEqual(s.detail["underlying_buildup_source"], "FUTURES")
        # a bearish underlying is NOT adverse for a PE
        s, _ = flow_oi(p, st_for(p), inp(bid=99.0, und_flow_bias="DOWN", spot=24900.0), P)
        self.assertEqual(s.status, NONE)


class ExhaustionTest(unittest.TestCase):
    def test_spec_example(self):
        # long CE rose sharply; underlying stops making new highs, intensity 88 -> 49,
        # buy volume weakens, EMA momentum turns bearish -> exit at 3 signals
        p = pos(high=150.0)
        st = st_for(p, peak_intensity=88.0, und_best=25200.0, und_best_ms=T0 - 400_000)
        i = inp(bid=140.0, spot=25150.0, volume_signal="Bearish Volume", em_confidence=73.0,
                ema9=25140.0, ema26=25150.0, ema_bar_ts_ms=T0)
        from app.probability_engine import intensity_score
        cur = intensity_score("Bearish Volume", "CE", False, 73.0)
        self.assertEqual(cur, 49.0)
        s = exhaustion(p, st, i, P, [[T0, -10.0]], cur)
        self.assertEqual(s.status, EXIT)
        self.assertTrue({"no_follow_through", "intensity_falling", "ema_momentum_weak"} <= set(s.evidence))
        # threshold 5 -> only a protective warning
        self.assertEqual(exhaustion(p, st, i, replace(P, exhaustion_signals=5), [[T0, -10.0]], cur).status, NONE)
        self.assertEqual(exhaustion(p, st, i, replace(P, exhaustion_signals=4), [[T0, -10.0]], cur).status, WARNING)

    def test_missing_inputs_do_not_count(self):
        p = pos()
        s = exhaustion(p, st_for(p), inp(bid=100.0), P, [], None)
        self.assertEqual((s.status, s.detail["count"]), (NONE, 0))
        self.assertIn("supertrend_reversal", s.detail["missing"])

    def test_put_reads_higher_lows_and_call_supertrend(self):
        p = pos(side="PE")
        i = inp(bid=100.0, st_bias="CALL", und_swing_lows=(24900.0, 24950.0), und_imbalance="BULLISH")
        s = exhaustion(p, st_for(p), i, P, [], None)
        self.assertEqual(set(s.evidence), {"supertrend_reversal", "structure_failing", "imbalance_weak"})

    def test_volume_weakening_and_greeks_regime_are_side_aware(self):
        i = inp(bid=100.0, volume_weak_ce=True, volume_weak_pe=False, greeks_regime="DISTRIBUTION")
        ce, pe = pos(), pos(side="PE")
        self.assertEqual(set(exhaustion(ce, st_for(ce), i, P, [], None).evidence),
                         {"volume_weakening", "greeks_regime_adverse"})
        self.assertEqual(exhaustion(pe, st_for(pe), i, P, [], None).evidence, ())
        s = exhaustion(ce, st_for(ce), inp(bid=100.0, greeks_regime="NEUTRAL"), P, [], None)
        self.assertNotIn("greeks_regime_adverse", s.evidence)
        self.assertIn("volume_weakening", s.detail["missing"])

    def test_accumulation_is_not_adverse_for_puts(self):
        pe = pos(side="PE")
        acc = exhaustion(pe, st_for(pe), inp(bid=100.0, greeks_regime="ACCUMULATION"), P, [], None)
        self.assertNotIn("greeks_regime_adverse", acc.evidence)
        mk = exhaustion(pe, st_for(pe), inp(bid=100.0, greeks_regime="MARKUP"), P, [], None)
        self.assertIn("greeks_regime_adverse", mk.evidence)
        ce = pos()
        md = exhaustion(ce, st_for(ce), inp(bid=100.0, greeks_regime="MARKDOWN"), P, [], None)
        self.assertIn("greeks_regime_adverse", md.evidence)


class GreeksTest(unittest.TestCase):
    def test_theta_burden_formula(self):
        self.assertEqual(theta_burden_pct(-5.0, 1.0, 100.0), 5.0)              # overnight, 1 day
        self.assertEqual(theta_burden_pct(-5.0, 60 / 1440, 100.0), 0.2083)     # intraday, 60 min left

    def test_stale_greeks_disable(self):
        p = pos()
        s = greeks(p, st_for(p), inp(bid=100.0, delta=0.2, greeks_fresh=False), P, True)
        self.assertEqual((s.status, s.evidence), (DISABLED, ("GREEKS_STALE",)))

    def test_theta_alone_never_exits(self):
        p = pos()
        g = dict(greeks_fresh=True, delta=0.5, theta=-6.0, iv=20.0, hold_minutes_left=60.0)
        s = greeks(p, st_for(p, entry_delta=0.5, entry_iv=20.0), inp(bid=100.0, **g),
                   replace(P, trading_mode="overnight"), True)
        self.assertEqual((s.status, s.evidence, s.detail["theta_burden_pct"]), (WARNING, ("THETA_BURDEN",), 6.0))

    def test_theta_vs_expected_move(self):
        # 0.2 % move x delta 0.5 on spot 25000 = 25 pts -> 25 % of a 100 premium: theta is affordable
        p = pos()
        g = dict(greeks_fresh=True, delta=0.5, theta=-6.0, em_pct=0.2, spot=25000.0, hold_minutes_left=60.0)
        s = greeks(p, st_for(p, entry_delta=0.5), inp(bid=100.0, **g), P, False)
        self.assertEqual(s.status, NONE)
        s = greeks(p, st_for(p, entry_delta=0.5), inp(bid=100.0, **dict(g, em_pct=0.001)), P, False)
        self.assertEqual(s.evidence, ("THETA_BURDEN",))                        # 0.0125 % < 0.25 % + costs

    def test_delta_decay_needs_corroboration(self):
        p = pos()
        g = dict(greeks_fresh=True, delta=0.30, theta=-1.0, iv=17.0, hold_minutes_left=60.0)
        st = st_for(p, entry_delta=0.50, entry_iv=20.0)
        s = greeks(p, st, inp(bid=100.0, **g), P, False)
        self.assertEqual((s.status, set(s.evidence)), (WARNING, {"DELTA_DECAY", "IV_CRUSH"}))
        self.assertEqual(greeks(p, st, inp(bid=100.0, **g), P, True).status, EXIT)


class AggregatorTest(unittest.TestCase):
    def test_spec_command_example(self):
        # TSL 138, Fib 138.2, price 137.5, exhaustion firing -> primary TSL, all reasons recorded
        p = pos(high=150.0)
        st = st_for(p, fib_breach_n=1, peak_intensity=88.0, und_best=25200.0, und_best_ms=T0 - 400_000)
        i = inp(bid=137.5, tsl_stop=138.0, tsl_activated=True, tsl_status="ACTIVE", tsl_highest=150.0,
                spot=25150.0, volume_signal="Bearish Volume", em_confidence=73.0, st_bias="PUT",
                ema9=25140.0, ema26=25150.0, ema_bar_ts_ms=T0)
        st, dec = evaluate(p, st, i, P)
        self.assertTrue(dec.should_exit)
        self.assertEqual(dec.primary_reason, TRAILING_STOP)
        self.assertEqual(dec.triggered_reasons, (TRAILING_STOP, FIB, EXHAUSTION))
        self.assertEqual(dec.urgency, "HIGH")
        cmd = build_command(p, mark_emitted(st, T0), dec, T0)
        self.assertEqual(cmd["command"], "EXIT_POSITION")
        self.assertEqual((cmd["trade_id"], cmd["position_side"], cmd["quantity"]), ("OR-1", "LONG", 150.0))
        self.assertEqual((cmd["primary_reason"], cmd["triggered_reasons"]),
                         ("TRAILING_STOP_HIT", ["TRAILING_STOP_HIT", "FIBONACCI_0236_BREACH", "TREND_EXHAUSTION"]))
        self.assertEqual((cmd["entry_price"], cmd["current_price"], cmd["trailing_stop_price"],
                          cmd["fibonacci_0236_price"]), (100.0, 137.5, 138.0, 138.2))
        self.assertEqual(cmd["urgency"], "HIGH")
        self.assertTrue(cmd["timestamp"].endswith("+05:30"))

    def _sigs(self, **status):
        from app.exit_decision import Signal
        names = [FIXED_STOP, TRAILING_STOP, FIB, SPREAD, FLOW_OI, GREEKS, EXHAUSTION]
        return {n: Signal(n, status.get(n, NONE)) for n in names}

    def test_soft_signals_need_confirmation(self):
        s = self._sigs(**{FLOW_OI: EXIT})
        self.assertFalse(aggregate(s, P)[0])                                    # 1 < 2 signals
        self.assertIn(FLOW_OI, aggregate(s, P)[3])                              # kept as a warning
        s = self._sigs(**{FLOW_OI: EXIT, EXHAUSTION: WARNING})
        should, primary, trig, _w, urg, _x = aggregate(s, P)
        self.assertEqual((should, primary, trig, urg), (True, FLOW_OI, (FLOW_OI,), "MEDIUM"))
        self.assertTrue(aggregate(self._sigs(**{FLOW_OI: EXIT}), replace(P, confirm_signals=1))[0])
        self.assertFalse(aggregate(self._sigs(**{FLOW_OI: WARNING, EXHAUSTION: WARNING}), P)[0])

    def test_hard_stops_bypass_confirmation_and_win_priority(self):
        s = self._sigs(**{EXHAUSTION: EXIT, FIXED_STOP: EXIT, FIB: EXIT})
        should, primary, trig, _w, urg, _x = aggregate(s, P)
        self.assertEqual((should, primary, urg), (True, FIXED_STOP, "HIGH"))
        self.assertEqual(trig, (FIXED_STOP, FIB, EXHAUSTION))
        self.assertEqual(aggregate(self._sigs(**{SPREAD: EXIT}), P)[1], SPREAD)

    def test_one_command_per_position(self):
        p = pos()
        st, dec = evaluate(p, None, inp(bid=91.0), P)
        self.assertTrue(should_emit(st, dec))
        st = mark_emitted(st, T0)
        st, dec = evaluate(p, st, inp(T0 + 1000, bid=90.0), P)
        self.assertTrue(dec.should_exit)
        self.assertFalse(should_emit(st, dec))

    def test_stale_market_data_alerts_and_optional_exit(self):
        p = pos()
        st, dec = evaluate(p, None, inp(), P)
        self.assertFalse(dec.should_exit)
        self.assertIn(DATA_STALE, dec.alerts)
        self.assertIn("GREEKS_STALE", dec.alerts)
        pol = replace(P, stale_exit_sec=30.0)
        st, dec = evaluate(p, st, inp(T0 + 31_000), pol)
        self.assertEqual((dec.should_exit, dec.primary_reason, dec.execution_policy), (True, DATA_STALE, "EMERGENCY"))


class PolicyTest(unittest.TestCase):
    def test_defaults_match_spec_prototype(self):
        p = ExitPolicy.from_env({})
        self.assertEqual((p.fib_level, p.max_spread_pct, p.confirm_signals, p.trading_mode, p.trail_fallback_pct),
                         (0.236, 1.0, 2, "intraday", 6.0))
        self.assertFalse(p.tsl_confirm)
        self.assertEqual(p.mode, "shadow")

    def test_env_overrides(self):
        p = ExitPolicy.from_env({"EXIT_FIB_LEVEL": "0.382", "EXIT_MAX_SPREAD_PCT": "1.5", "EXIT_CONFIRM_SIGNALS": "3",
                                 "EXIT_TRADING_MODE": "overnight", "TSL_CONFIRM_EXIT": "1",
                                 "EXIT_ENGINE_MODE": "ACTIVE", "EXIT_STALL_SEC": "bad"})
        self.assertEqual((p.fib_level, p.max_spread_pct, p.confirm_signals, p.trading_mode, p.mode),
                         (0.382, 1.5, 3, "overnight", "active"))
        self.assertTrue(p.tsl_confirm)
        self.assertEqual(p.stall_sec, 300.0)


class JournalHooksTest(unittest.TestCase):
    def test_journal_decision_modes(self):
        doc = {"trade_id": "OR-1", "should_exit": True, "primary_reason": TRAILING_STOP, "updated_ms": T0}
        self.assertIsNone(journal_exit_decision(doc, "OR-1", T0, "shadow", 15_000))
        self.assertEqual(journal_exit_decision(doc, "OR-1", T0 + 1000, "active", 15_000), "TRAILING_STOP")
        self.assertEqual(journal_exit_decision(dict(doc, primary_reason=FIXED_STOP), "OR-1", T0, "active", 15_000), "SL")
        self.assertEqual(journal_exit_decision(dict(doc, primary_reason=FIB), "OR-1", T0, "active", 15_000), FIB)
        self.assertIsNone(journal_exit_decision(doc, "OR-1", T0 + 20_000, "active", 15_000))     # engine stale
        self.assertIsNone(journal_exit_decision(dict(doc, should_exit=False), "OR-1", T0, "active", 15_000))

    def test_record_fields(self):
        p = pos()
        doc = {"trade_id": "OR-1", "should_exit": True, "primary_reason": TRAILING_STOP, "mode": "shadow",
               "triggered_reasons": [TRAILING_STOP, FIB], "warnings": [SPREAD], "urgency": "HIGH",
               "fib_price": 138.2, "trailing_stop": 138.0, "snapshot": {"bid": 137.5, "delta": 0.4}}
        f = journal_fields(doc, p, "TRAILING_STOP")
        self.assertEqual(json.loads(f["exit_secondary_reasons"]), [FIB])
        self.assertEqual(json.loads(f["exit_snapshot"]), {"bid": 137.5, "delta": 0.4})
        self.assertEqual((f["exit_fib_price"], f["exit_tsl_price"]), (138.2, 138.0))
        f = journal_fields(doc, p, "TIME")                                       # journal closed for another reason
        self.assertEqual(json.loads(f["exit_secondary_reasons"]), [TRAILING_STOP, FIB])
        self.assertEqual(journal_fields({}, p, "SL"), {"exit_engine_status": ""})


PF = replace(P, trail_fallback_pct=0.0)      # isolate the Fib rule (no fallback trail)


class RunnerIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.r = FakeRedis()
        self.p = pos(high=150.0, last_premium=150.0)
        self.r.set(f"md:position:open:{self.p.tradingsymbol}", json.dumps(self.p.to_dict()))

    def quote(self, now, bid, ask):
        self.r.set(f"md:bidask:latest:{self.p.tradingsymbol}",
                   json.dumps({"ts_ms": str(now), "bid": str(bid), "ask": str(ask), "bid_qty": "900"}))

    def test_one_command_and_decision_doc(self):
        self.quote(T0, 138.0, 138.1)
        rxe.run_once(self.r, T0, PF)
        self.assertNotIn("md:exit:command", self.r.streams)                     # 1st tick below Fib
        self.quote(T0 + 1000, 138.0, 138.1)
        rxe.run_once(self.r, T0 + 1000, PF)
        self.quote(T0 + 2000, 137.9, 138.0)
        rxe.run_once(self.r, T0 + 2000, PF)
        cmds = self.r.streams["md:exit:command"]
        self.assertEqual(len(cmds), 1)                                          # never twice
        self.assertEqual((cmds[0]["primary_reason"], cmds[0]["fibonacci_0236_price"]), (FIB, "138.2"))
        doc = json.loads(self.r.get("md:exit:decision:OR-1"))
        self.assertTrue(doc["should_exit"])
        self.assertEqual(doc["snapshot"]["bid"], 137.9)
        self.assertIn("md:exit", self.r.streams)

    def test_journal_closes_on_engine_decision_when_active(self):
        self.quote(T0, 138.0, 138.1)
        rxe.run_once(self.r, T0, PF)
        rxe.run_once(self.r, T0 + 500, PF)
        with mock.patch.object(rtj, "is_eod", return_value=False), \
                mock.patch.object(rtj, "EXIT_ENGINE_MODE", "shadow"):
            rtj.mark_all(self.r, T0 + 600, mode="shadow")
        self.assertIsNotNone(self.r.get(f"md:position:open:{self.p.tradingsymbol}"))   # shadow: unchanged
        with mock.patch.object(rtj, "is_eod", return_value=False), \
                mock.patch.object(rtj, "EXIT_ENGINE_MODE", "active"):
            rtj.mark_all(self.r, T0 + 600, mode="paper")
        self.assertIsNone(self.r.get(f"md:position:open:{self.p.tradingsymbol}"))
        rec = self.r.streams["md:journal"][-1]
        self.assertEqual((rec["exit_reason"], rec["exit_primary_reason"]), (FIB, FIB))
        self.assertEqual(json.loads(rec["exit_snapshot"])["fib_price"], 138.2)
        req = self.r.streams["md:exec:exit_request"][-1]
        self.assertEqual((req["reason"], req["primary_reason"], req["urgency"]), (FIB, FIB, "HIGH"))

    def test_stale_data_exit_policy_closes_without_a_bid(self):
        pol = replace(PF, stale_exit_sec=30.0)
        rxe.run_once(self.r, T0, pol)                                           # no quote at all
        self.assertNotIn("md:exit:command", self.r.streams)
        rxe.run_once(self.r, T0 + 31_000, pol)
        self.assertEqual(self.r.streams["md:exit:command"][0]["primary_reason"], DATA_STALE)
        with mock.patch.object(rtj, "is_eod", return_value=False), \
                mock.patch.object(rtj, "EXIT_ENGINE_MODE", "active"):
            rtj.mark_all(self.r, T0 + 31_500, mode="shadow")
        rec = self.r.streams["md:journal"][-1]
        self.assertEqual((rec["exit_reason"], rec["exit_premium"]), (DATA_STALE, "150.0"))   # last mark

    def test_minutes_left_uses_time_stop_and_eod(self):
        self.assertEqual(rxe.minutes_left(self.p, T0), 60.0)                    # 10:15 IST, time stop +60 min
        self.assertEqual(rxe.minutes_left(replace(self.p, time_stop_ms=0), T0), 305.0)   # to 15:20


if __name__ == "__main__":
    unittest.main()


class FuturesWarmupTest(unittest.TestCase):
    def test_half_filled_window_required(self):
        self.assertFalse(rxe.futures_warmed({"window_sec": 300, "window_span_sec": 60.0}))
        self.assertTrue(rxe.futures_warmed({"window_sec": 300, "window_span_sec": 150.0}))
        self.assertTrue(rxe.futures_warmed({"buildup_type": "LONG_BUILDUP"}))
