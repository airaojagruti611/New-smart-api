"""Liquidity Score follow-ups: journal scale-out tranches, RED confirmation, steadier direction."""

from __future__ import annotations

import json
import unittest
from dataclasses import replace
from unittest import mock

import run_trade_journal as rtj
from app.exit_decision import EXIT, NONE, WARNING, ExitInputs, ExitPolicy, spread, spread_pct
from app.liquidity_score import SpotHistory, price_moving_toward, scale_out_decision
from app.trade_journal import PaperPosition, scale_out_lots, split_scale_out
from tests.test_exit_decision import pos as exit_pos, st_for
from tests.test_order_executor_runner import T0, FakeRedis

TSYM = "NIFTY26OCT25000CE"
KEY = f"md:position:open:{TSYM}"


def position(lots=10, entry=100.0, **kw) -> PaperPosition:
    d = dict(trade_id="NIFTY-1", symbol="NIFTY", tradingsymbol=TSYM, side="CE", strike=25000.0,
             lots=lots, lot_size=75.0, qty=lots * 75.0, entry_premium=entry, entry_ts_ms=T0 - 600_000,
             sl_premium=80.0, target_premium=1e9, time_stop_ms=T0 + 3_600_000, entry_spot=25000.0,
             context={"entry_charges": "100.0"}, last_premium=entry, max_premium=entry, min_premium=entry,
             orig_qty=lots * 75.0)
    d.update(kw)
    return PaperPosition(**d)


def liq(r, eval_ms, pct=25, band="GREEN", in_position="1", data_ms=None):
    r.set(f"md:liquidity:score:latest:{TSYM}", json.dumps({
        "ts_ms": str(data_ms if data_ms is not None else eval_ms), "eval_ts_ms": str(eval_ms),
        "in_position": in_position, "liquidity_band": band, "liquidity_score": "80",
        "scale_out_exit_pct": str(pct), "scale_out_reason": "2_of_5_conditions_met"}))


class ScaleOutLotsTest(unittest.TestCase):
    def test_cumulative_tranches_of_original(self):
        p = position(10)
        self.assertEqual(scale_out_lots(p, 25), 2)                      # 2 of 10 sold
        p = replace(p, lots=8, qty=600.0)
        self.assertEqual(scale_out_lots(p, 25), 0)                      # already there
        self.assertEqual(scale_out_lots(p, 40), 2)                      # 4 of 10 in total
        p = replace(p, lots=6, qty=450.0)
        self.assertEqual(scale_out_lots(p, 65), 2)                      # 6 of 10 in total

    def test_always_leaves_one_lot(self):
        self.assertEqual(scale_out_lots(position(1), 65), 0)
        self.assertEqual(scale_out_lots(position(2), 65), 1)
        self.assertEqual(scale_out_lots(position(3), 25), 0)            # 25% of 3 lots < 1 lot

    def test_split_charges_and_state(self):
        sold, left = split_scale_out(position(10, scale_pending_pct=25, scale_pending_eval_ms=5), 2, 25)
        self.assertEqual((sold.lots, sold.qty, left.lots, left.qty), (2, 150.0, 8, 600.0))
        self.assertEqual((sold.context["entry_charges"], left.context["entry_charges"]), ("20.0", "80.0"))
        self.assertEqual((left.scale_pct_done, left.scale_pending_pct, left.scale_pending_eval_ms), (25, 0, 0))
        self.assertEqual(left.orig_qty, 750.0)
        self.assertEqual(PaperPosition.from_dict(left.to_dict()), left)

    def test_old_position_docs_load(self):
        d = position().to_dict()
        for k in ("scale_pct_done", "scale_pending_pct", "scale_pending_eval_ms"):
            d.pop(k)
        self.assertEqual(PaperPosition.from_dict(d).scale_pct_done, 0)


class MaybeScaleOutTest(unittest.TestCase):
    def run_cycle(self, r, p, bid, now, mode="shadow", scale_mode="active"):
        return rtj.maybe_scale_out(r, KEY, p, bid, now, mode, scale_mode=scale_mode)

    def test_needs_two_evals_then_sells_tranche(self):
        r = FakeRedis()
        p = position(10)
        liq(r, T0, 25)
        p = self.run_cycle(r, p, 110.0, T0)
        self.assertEqual((p.lots, p.scale_pending_pct), (10, 25))       # pending, nothing sold
        p = self.run_cycle(r, p, 110.0, T0 + 1000)
        self.assertEqual(p.lots, 10)                                    # same eval: still waiting
        self.assertNotIn("md:journal", r.streams)
        liq(r, T0 + 3000, 25)
        p = self.run_cycle(r, p, 110.0, T0 + 3000)
        self.assertEqual((p.lots, p.qty, p.scale_pct_done), (8, 600.0, 25))
        rec = r.streams["md:journal"][0]
        self.assertEqual((rec["exit_reason"], rec["partial_exit"], rec["qty"], rec["remaining_lots"]),
                         ("SCALE_OUT_25", "1", "150.0", "8"))
        self.assertAlmostEqual(float(rec["gross_pnl"]), 10.0 * 150.0)
        self.assertAlmostEqual(float(rec["entry_charges"]), 20.0)
        # partial: realized PnL counted, but not a "trade", no stats / learning / closed record
        daily = json.loads(next(v for k, v in r.kv.items() if k.startswith("md:journal:daily:")))
        self.assertEqual((daily["trades"], daily["scale_outs"]), (0, 1))
        self.assertAlmostEqual(daily["realized_pnl"], float(rec["pnl"]))
        self.assertNotIn("md:journal:stats", r.kv)
        self.assertNotIn("md:journal:closed:NIFTY-1", r.kv)
        self.assertNotIn("md:journal:outcome", r.streams)
        self.assertNotIn("md:exec:exit_request", r.streams)            # shadow exec: bookkeeping only
        # the same 25% never fires twice; a higher tranche does
        liq(r, T0 + 6000, 25)
        self.assertEqual(self.run_cycle(r, p, 110.0, T0 + 6000).lots, 8)
        liq(r, T0 + 9000, 40)
        p = self.run_cycle(r, p, 111.0, T0 + 9000)
        liq(r, T0 + 12000, 65)
        p = self.run_cycle(r, p, 111.0, T0 + 12000)
        self.assertEqual((p.lots, p.scale_pct_done), (6, 40))           # confirmed = min(40, 65)

    def test_paper_mode_requests_only_the_tranche(self):
        r = FakeRedis()
        p = position(4)
        liq(r, T0, 65)
        p = self.run_cycle(r, p, 110.0, T0, mode="paper")
        liq(r, T0 + 3000, 65)
        p = self.run_cycle(r, p, 110.0, T0 + 3000, mode="paper")
        req = r.streams["md:exec:exit_request"][0]
        self.assertEqual((req["qty"], req["orig_qty"], req["reason"]), ("150.0", "300.0", "SCALE_OUT_65"))
        self.assertEqual(p.lots, 2)

    def test_blocked_cases(self):
        cases = [
            dict(bid=99.0),                                  # not in profit
            dict(band="RED"),                                # RED is the exit engine's full exit
            dict(in_position="0"),
            dict(data_ms=T0 - 120_000),                      # stale contract data
            dict(pct=0),
        ]
        for c in cases:
            r = FakeRedis()
            bid = c.pop("bid", 110.0)
            p = position(10)
            for t in (T0, T0 + 3000):
                liq(r, t, **{"pct": 25, **c})
                p = self.run_cycle(r, p, bid, t)
            self.assertEqual((p.lots, p.scale_pending_pct), (10, 0), c)
            self.assertNotIn("md:journal", r.streams, c)

    def test_stale_worker_ignored(self):
        r = FakeRedis()
        liq(r, T0, 25)
        p = self.run_cycle(r, position(10), 110.0, T0 + 60_000)
        self.assertEqual(p.scale_pending_pct, 0)

    def test_shadow_live_and_one_lot_never_sell(self):
        for kw in (dict(scale_mode="shadow"), dict(mode="live"), dict(lots=1)):
            r = FakeRedis()
            p = position(kw.pop("lots", 10))
            for t in (T0, T0 + 3000):
                liq(r, t, 25)
                p = self.run_cycle(r, p, 110.0, t, **kw)
            self.assertEqual(p.qty, p.orig_qty, kw)
            self.assertEqual(p.scale_pct_done, 25, kw)          # logged once, not every cycle
            self.assertNotIn("md:journal", r.streams, kw)

    def test_off_and_exit_pending(self):
        r = FakeRedis()
        liq(r, T0, 25)
        p = position(10)
        self.assertIs(self.run_cycle(r, p, 110.0, T0, scale_mode="off"), p)
        p2 = replace(p, exit_pending="SL")
        self.assertIs(self.run_cycle(r, p2, 110.0, T0), p2)


@mock.patch.object(rtj, "is_eod", return_value=False)
class MarkAllScaleOutTest(unittest.TestCase):
    def test_mark_all_scales_out_then_final_close_counts_once(self, _eod):
        r = FakeRedis()
        r.set(KEY, json.dumps(position(10).to_dict()))
        with mock.patch.object(rtj, "SCALE_OUT_MODE", "active"), \
                mock.patch.object(rtj, "EXIT_ENGINE_MODE", "shadow"), \
                mock.patch.object(rtj, "TSL_MODE", "shadow"):
            for t in (T0, T0 + 3000):
                r.set(f"md:bidask:latest:{TSYM}", json.dumps({"ts_ms": str(t), "bid": "110", "ask": "110.5"}))
                liq(r, t, 40)
                rtj.mark_all(r, t, mode="shadow")
            left = json.loads(r.get(KEY))
            self.assertEqual((left["lots"], left["qty"], left["scale_pct_done"]), (6, 450.0, 40))
            # SL on the remainder: the final record covers the 6 lots left, counted as one trade
            r.set(f"md:bidask:latest:{TSYM}", json.dumps({"ts_ms": str(T0 + 6000), "bid": "79", "ask": "79.5"}))
            rtj.mark_all(r, T0 + 6000, mode="shadow")
        self.assertIsNone(r.get(KEY))
        recs = r.streams["md:journal"]
        self.assertEqual([x["exit_reason"] for x in recs], ["SCALE_OUT_40", "SL"])
        self.assertEqual((recs[1]["qty"], recs[1]["scale_pct_done"]), ("450.0", "40"))
        daily = json.loads(next(v for k, v in r.kv.items() if k.startswith("md:journal:daily:")))
        self.assertEqual(daily["trades"], 1)
        self.assertAlmostEqual(daily["realized_pnl"], float(recs[0]["pnl"]) + float(recs[1]["pnl"]), places=2)


class RedConfirmTest(unittest.TestCase):
    def test_scale_out_red_needs_confirmation(self):
        kw = dict(price_near_top_oi_strike=False, spread_ratio_vs_avg=None, next_strike_oi_is_wall=False,
                  vol_oi_dropping=False, net_delta_flattening=False, in_position=True, band="RED")
        self.assertEqual(scale_out_decision(**kw).exit_pct, 100)                    # default: confirmed
        un = scale_out_decision(**kw, red_confirmed=False)
        self.assertEqual((un.exit_pct, un.reason), (0, "red_unconfirmed_0_of_5_conditions_met"))

    def test_exit_engine_red_streak(self):
        p = exit_pos(qty=150.0)
        st = st_for(p, entry_spread_pct=spread_pct(99.8, 100.2))
        P = ExitPolicy()
        s, _since, _n = spread(p, replace(st, spread_n=1, spread_since_ms=T0),
                               ExitInputs(now_ms=T0 + 1000, bid=99.9, ask=100.1, liquidity_band="RED",
                                          liquidity_red_streak=1), P)
        self.assertEqual(s.status, WARNING)
        self.assertIn("LIQUIDITY_RED_UNCONFIRMED", s.evidence)
        self.assertNotIn("LIQUIDITY_RED", s.evidence)
        for streak in (2, None):                                  # confirmed, or an older worker
            s, _since, _n = spread(p, replace(st, spread_n=1, spread_since_ms=T0),
                                   ExitInputs(now_ms=T0 + 1000, bid=99.9, ask=100.1, liquidity_band="RED",
                                              liquidity_red_streak=streak), P)
            self.assertEqual(s.status, EXIT, streak)
            self.assertIn("LIQUIDITY_RED", s.evidence)
        s, _since, _n = spread(p, replace(st, spread_n=1, spread_since_ms=T0),
                               ExitInputs(now_ms=T0 + 1000, bid=99.9, ask=100.1, liquidity_band="GREEN",
                                          liquidity_red_streak=0), P)
        self.assertEqual(s.status, NONE)

    def test_policy_from_env(self):
        self.assertEqual(ExitPolicy.from_env({"EXIT_LIQUIDITY_RED_CONFIRM": "3"}).liquidity_red_confirm, 3)


class DirectionTest(unittest.TestCase):
    def test_lookback_not_last_tick(self):
        h = SpotHistory(60.0)
        h.observe("NIFTY", 0.0, 24900.0)
        self.assertIsNone(h.spot_ago("NIFTY", 30.0))              # not enough history yet
        h.observe("NIFTY", 30.0, 24950.0)
        h.observe("NIFTY", 63.0, 24940.0)                         # tiny dip on the last tick
        self.assertEqual(h.spot_ago("NIFTY", 63.0), 24900.0)
        self.assertTrue(price_moving_toward(24940.0, h.spot_ago("NIFTY", 63.0), 25000.0))

    def test_tolerance_and_unknown(self):
        self.assertIsNone(price_moving_toward(24999.0, 24998.0, 25000.0))   # 1 pt < 0.02% of 25000
        self.assertFalse(price_moving_toward(24900.0, 24950.0, 25000.0))
        self.assertIsNone(price_moving_toward(24900.0, None, 25000.0))

    def test_history_trimmed(self):
        h = SpotHistory(60.0)
        for t in range(0, 1000, 3):
            h.observe("X", float(t), 100.0 + t)
        self.assertLess(len(h._q["X"]), 50)


if __name__ == "__main__":
    unittest.main()
