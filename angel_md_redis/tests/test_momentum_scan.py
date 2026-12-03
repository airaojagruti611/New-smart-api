"""Momentum shortlist: scoring, expired-contract guard, ranking, ICARE gate, worker wiring."""

from __future__ import annotations

import datetime as dt
import json
import unittest

import run_icare
import run_momentum_scan as rms
import scan_step1_step2 as legacy
from app.icare import evaluate
from app.momentum_scan import (
    MomentumConfig, OptSnap, StockSnap, evaluate_stock, gate_reasons, option_live, rank_shortlist, roc_pct,
    shortlist_doc,
)
from tests.test_icare import CFG as ICARE_CFG, _inp, _pf

TODAY = dt.date(2026, 12, 3)
NOW = int(dt.datetime(2026, 12, 3, 11, 0, tzinfo=rms.IST).timestamp() * 1000)
EXP = "2026-12-29"
CFG = MomentumConfig()


def stock(ltp=1030.0, pc=1000.0, h=1032.0, l=1001.0, age_ms=1000, sym="TCS"):
    return StockSnap(sym, ltp, pc, h, l, NOW - age_ms)


def opt(cp="CE", strike=1030.0, ltp=30.0, pc=20.0, h=31.0, expiry=EXP, age_ms=1000, bid=29.9, ask=30.1,
        und="TCS"):
    return OptSnap(f"{und}26DEC{int(strike)}{cp}", und, expiry, strike, cp, ltp, pc, h, pc, bid, ask, NOW - age_ms)


def chain(**ce):
    return [opt(**ce), opt(cp="PE", ltp=12.0, pc=20.0, h=22.0)]


def history(start_px, end_px, minutes=20):
    step = (end_px - start_px) / minutes
    return [(NOW - (minutes - i) * 60_000, start_px + step * i) for i in range(minutes)]


def ev(st=None, options=None, **kw):
    return evaluate_stock(stock() if st is None else st, chain() if options is None else options,
                          NOW, TODAY, CFG, **kw)


class EvaluateTest(unittest.TestCase):
    def test_strong_up_move_is_eligible_ce(self):
        res = ev(history=history(1010, 1029), rvol=2.5, trend_signal="BUY CALL")
        self.assertTrue(res.eligible, res.reasons)
        self.assertEqual((res.direction, res.side), ("UP", "CE"))
        self.assertEqual(res.option, "TCS26DEC1030CE")
        self.assertGreater(res.score, 85)
        self.assertEqual(res.components["opt_confirm"], 10.0)
        self.assertAlmostEqual(res.leverage, 50.0 / 3.0)

    def test_down_move_picks_pe(self):
        st = stock(ltp=970.0, h=999.0, l=968.0)
        opts = [opt(cp="PE", strike=970.0, ltp=28.0, pc=18.0, h=29.0), opt(cp="CE", strike=970.0, ltp=9.0)]
        res = ev(st, opts)
        self.assertTrue(res.eligible, res.reasons)
        self.assertEqual((res.direction, res.side), ("DOWN", "PE"))
        self.assertAlmostEqual(res.range_pos, 29 / 31)

    def test_faded_stock_not_eligible(self):
        res = ev(stock(ltp=1012.0, h=1032.0, l=1001.0))      # +1.2% but gave back most of the day's move
        self.assertIn("faded_from_extreme", res.reasons)
        self.assertFalse(res.eligible)

    def test_small_move_not_eligible(self):
        self.assertIn("move_below_min", ev(stock(ltp=1005.0, h=1006.0)).reasons)

    def test_option_faded_from_high(self):
        res = ev(options=chain(ltp=24.0, h=40.0))
        self.assertIn("option_faded_from_high", res.reasons)

    def test_option_not_expanding(self):
        self.assertIn("option_not_expanding", ev(options=chain(ltp=19.0, h=21.0)).reasons)

    def test_both_sides_up_is_volatility_not_direction(self):
        opts = [opt(), opt(cp="PE", ltp=25.0, pc=20.0, h=26.0)]
        res = ev(options=opts)
        self.assertIn("both_sides_up_iv_expansion", res.flags)
        self.assertEqual(res.components["opt_confirm"], 0.0)

    def test_wide_spread_rejected(self):
        self.assertIn("option_spread_wide", ev(options=chain(bid=27.0, ask=33.0)).reasons)

    def test_expired_option_never_used(self):
        res = ev(options=[opt(expiry="2026-11-26")])
        self.assertIn("no_live_atm_option", res.reasons)
        self.assertEqual(res.option, "")

    def test_non_active_expiry_ignored(self):
        res = ev(options=[opt(expiry="2027-01-26")], active_expiry=EXP)
        self.assertIn("no_live_atm_option", res.reasons)
        self.assertTrue(ev(options=chain(), active_expiry=EXP).eligible)

    def test_stale_option_tick_ignored(self):
        self.assertIn("no_live_atm_option", ev(options=[opt(age_ms=10 * 60_000)]).reasons)

    def test_stale_stock_tick(self):
        self.assertEqual(ev(stock(age_ms=10 * 60_000)).reasons, ["stale_tick"])

    def test_no_tick_today(self):
        res = evaluate_stock(None, [], NOW, TODAY, CFG, symbol="tcs")
        self.assertEqual((res.symbol, res.reasons), ("TCS", ["no_tick_today"]))

    def test_universe_and_ban(self):
        res = ev(in_universe=False, banned=True)
        self.assertIn("not_in_fo_universe", res.reasons)
        self.assertIn("fo_ban_period", res.reasons)

    def test_atm_is_nearest_strike(self):
        opts = [opt(strike=1000.0), opt(strike=1040.0), opt(strike=1020.0)]
        self.assertEqual(ev(options=opts).option_strike, 1020.0)   # spot 1030: 1020 and 1040 tie -> lower

    def test_missing_optional_inputs_score_zero_and_flag(self):
        res = ev()
        for k in ("roc5", "roc15", "rvol", "trend"):
            self.assertEqual(res.components[k], 0.0)
        self.assertIn("rvol_unavailable", res.flags)

    def test_roc_against_direction_scores_zero(self):
        res = ev(history=history(1050, 1031))
        self.assertLess(res.roc5_pct, 0)
        self.assertEqual(res.components["roc5"], 0.0)


class HelpersTest(unittest.TestCase):
    def test_option_live(self):
        self.assertTrue(option_live(opt(expiry=TODAY.isoformat()), TODAY, None))   # expiry day still tradable
        self.assertFalse(option_live(opt(expiry="2026-12-02"), TODAY, None))
        self.assertFalse(option_live(opt(expiry=""), TODAY, None))

    def test_roc(self):
        h = [(NOW - 10 * 60_000, 100.0), (NOW - 5 * 60_000, 102.0), (NOW - 60_000, 103.0)]
        self.assertAlmostEqual(roc_pct(h, NOW, 5, 104.0), (104 / 102 - 1) * 100)
        self.assertIsNone(roc_pct(h, NOW, 15, 104.0))

    def test_rank_and_doc(self):
        a = ev(history=history(1010, 1029), rvol=2.0)
        b = ev()
        c = ev(stock(ltp=1005.0, h=1006.0, sym="INFY"))
        b.symbol = "WIPRO"
        top = rank_shortlist([b, c, a], top_n=1)
        self.assertEqual([r.symbol for r in top], ["TCS"])
        doc = shortlist_doc([a, b, c], NOW, TODAY, MomentumConfig(top_n=5))
        self.assertEqual((doc["count"], doc["eligible"], doc["scanned"]), (2, 2, 3))
        self.assertEqual(doc["symbols"][0]["side"], "CE")
        self.assertEqual(doc["reject_counts"], {"move_below_min": 1})


def doc(symbols=(("TCS", "CE"),), age_ms=1000, date=TODAY.isoformat()):
    return {"ts_ms": NOW - age_ms, "date": date, "symbols": [{"symbol": s, "side": d} for s, d in symbols]}


class GateTest(unittest.TestCase):
    def g(self, d, sym="TCS", side="CE"):
        return gate_reasons(d, sym, side, NOW, TODAY, 180_000)

    def test_gate(self):
        self.assertEqual(self.g(doc()), [])
        self.assertEqual(self.g(doc(), side="PE"), ["momentum_side_mismatch"])
        self.assertEqual(self.g(doc(), sym="INFY"), ["momentum_not_shortlisted"])
        self.assertEqual(self.g(None), ["momentum_shortlist_unavailable"])
        self.assertEqual(self.g(doc(age_ms=600_000)), ["momentum_shortlist_stale"])
        self.assertEqual(self.g(doc(date="2026-12-02")), ["momentum_shortlist_stale"])

    def test_icare_rejects_on_block_reasons(self):
        res = evaluate(_inp(momentum_block_reasons=["momentum_not_shortlisted"]), _pf(), ICARE_CFG)
        self.assertEqual(res.status, "REJECTED")
        self.assertIn("momentum_not_shortlisted", res.reasons)
        self.assertNotIn("momentum_not_shortlisted", evaluate(_inp(), _pf(), ICARE_CFG).reasons)


class KV:
    def __init__(self, kv=None):
        self.kv = kv or {}

    def get(self, k):
        return self.kv.get(k)


class RunnerGateTest(unittest.TestCase):
    def setUp(self):
        self.r = KV({run_icare.MOMENTUM_SHORTLIST_KEY: json.dumps(doc())})
        self.now = NOW

    def gate(self, prob, mode):
        return run_icare.momentum_gate(self.r, prob, self.now, mode=mode, max_age_ms=180_000)

    def test_modes(self):
        miss = {"symbol": "INFY", "side": "CE"}
        self.assertEqual(self.gate(miss, "off"), ([], []))
        self.assertEqual(self.gate(miss, "shadow"), ([], ["momentum_shadow:momentum_not_shortlisted"]))
        self.assertEqual(self.gate(miss, "enforce"), (["momentum_not_shortlisted"], []))
        self.assertEqual(self.gate({"symbol": "TCS", "side": "CE"}, "enforce"), ([], []))

    def test_reentry_exempt(self):
        self.assertEqual(self.gate({"symbol": "INFY", "side": "CE", "reentry": "1"}, "enforce"), ([], []))

    def test_build_inputs_carries_block(self):
        inp = run_icare.build_inputs({"symbol": "INFY"}, {}, {}, momentum_block=["momentum_not_shortlisted"])
        self.assertEqual(inp.momentum_block_reasons, ["momentum_not_shortlisted"])


class FakeStreams:
    """xread over pre-loaded streams (ids 'ms-seq'), plus the hash/set/kv reads scan() needs."""

    def __init__(self, streams, hashes=None, sets=None, kv=None):
        self.streams, self.hashes, self.sets, self.kv = streams, hashes or {}, sets or {}, kv or {}

    @staticmethod
    def _key(i):
        a, b = i.split("-")
        return int(a), int(b)

    def xread(self, last_ids, count=None, block=None):
        out = []
        for s, last in last_ids.items():
            msgs = [(i, f) for i, f in self.streams.get(s, []) if self._key(i) > self._key(last)][:count]
            if msgs:
                out.append((s, msgs))
        return out

    def hgetall(self, k):
        return dict(self.hashes.get(k, {}))

    def smembers(self, k):
        return set(self.sets.get(k, set()))

    def get(self, k):
        return self.kv.get(k)


class WorkerTest(unittest.TestCase):
    def test_reads_only_today_and_skips_expired(self):
        start = int(rms.day_start_id(TODAY).split("-")[0])
        yday = start - 3600_000
        eq = [
            (f"{yday}-0", {"symbol": "TCS", "ltp": "1100", "c": "1000", "h": "1100", "l": "1000",
                           "ts_recv": str(yday)}),
            (f"{NOW - 2000}-0", {"symbol": "TCS", "ltp": "1030", "c": "1000", "h": "1032", "l": "1001",
                                 "ts_recv": str(NOW - 2000)}),
        ]
        base = {"underlying": "TCS", "strike": "1030", "o": "20", "c": "20", "bid": "29.9", "ask": "30.1",
                "ts_recv": str(NOW - 2000)}
        op = [
            (f"{NOW - 2000}-1", {**base, "tradingsymbol": "TCS26NOV1030CE", "expiry": "2026-11-26", "cp": "CE",
                                 "ltp": "90", "h": "91"}),
            (f"{NOW - 2000}-2", {**base, "tradingsymbol": "TCS26DEC1030CE", "expiry": EXP, "cp": "CE",
                                 "ltp": "30", "h": "31"}),
            (f"{NOW - 2000}-3", {**base, "tradingsymbol": "TCS26DEC1030PE", "expiry": EXP, "cp": "PE",
                                 "ltp": "12", "h": "22"}),
        ]
        r = FakeStreams({rms.STREAM_EQ: eq, rms.STREAM_OPT: op},
                        hashes={rms.ACTIVE_EXPIRY_KEY: {"TCS": EXP}}, sets={rms.UNIVERSE_KEY: {"TCS"}})
        state = rms.ScanState(TODAY)
        while state.ingest(r):
            pass
        self.assertEqual(state.stocks["TCS"].ltp, 1030.0)      # yesterday's 1100 tick never read
        results, d = rms.scan(r, state, ["TCS", "INFY"], NOW, CFG)
        self.assertEqual(d["count"], 1)
        self.assertEqual(d["symbols"][0]["option"], "TCS26DEC1030CE")
        self.assertIn("no_tick_today", results[1].reasons)
        self.assertIn("options_dropped=1", results[0].flags)  # the expired NOV contract

    def test_window(self):
        at = lambda h, m: int(dt.datetime(2026, 12, 3, h, m, tzinfo=rms.IST).timestamp() * 1000)
        self.assertFalse(rms.in_window(at(9, 15)))
        self.assertTrue(rms.in_window(at(9, 16)))
        self.assertFalse(rms.in_window(at(15, 31)))

    def test_rvol_and_trend_freshness(self):
        fresh = {"ts_ms": NOW - 1000, "intraday_volume": {"available": True, "increase_pct": 80.0}}
        self.assertAlmostEqual(rms.rvol_from_addons(fresh, NOW), 1.8)
        self.assertIsNone(rms.rvol_from_addons({**fresh, "ts_ms": NOW - 3600_000}, NOW))
        self.assertEqual(rms.trend_from_confirm({"ts_ms": NOW, "signal": "BUY CALL"}, NOW), "BUY CALL")
        self.assertEqual(rms.trend_from_confirm({"ts_ms": NOW - 3600_000, "signal": "BUY CALL"}, NOW), "")


class LegacyScannerTest(unittest.TestCase):
    def test_option_not_expired(self):
        self.assertTrue(legacy.option_not_expired({"expiry": "2026-12-03"}, TODAY))
        self.assertFalse(legacy.option_not_expired({"expiry": "2026-11-26"}, TODAY))
        self.assertFalse(legacy.option_not_expired({}, TODAY))


if __name__ == "__main__":
    unittest.main()
