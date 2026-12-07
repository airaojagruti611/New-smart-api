"""Module 20 exit learning on Fyers (JOURNAL_FYERS_TEST_PLAN.md): profit-lock replay, probability
labels = live estimate, market context read only from closed bars, final-period lock, evidence store."""

import datetime as dt
import json
import random
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd

from lab import live_code  # noqa: F401
from lab import evidence as EV
from lab import exit_learning as X
from lab import labels as L
from lab import market_context as MC
from lab.adaptive import CTX_COLS, Context
from lab.live_code import IST
from app.journal_engine.exit_probability import estimate
from app.journal_engine.exit_replay import TradePath, replay

DAY = dt.date(2026, 10, 5)


def _end(h, m, day=DAY):
    return int(dt.datetime(day.year, day.month, day.day, h, m, tzinfo=IST).timestamp() * 1000) + 59_999


def _path(rows):
    return pd.DataFrame([{"setup_id": "X|1|CE", "strike_offset": 0, "ts_ms": t, "o": c, "h": c, "l": lo, "c": c,
                          "v": 1, "traded": True, "iv": 30, "delta": .5, "gamma": .01} for t, lo, c in rows])


def _ctx(ts_list, bull):
    d = {c: [np.nan] * len(ts_list) for c in CTX_COLS}
    d.update(ts_ms=ts_list, st_bull=[bull] * len(ts_list), st_bear=[0] * len(ts_list), st_total=[4] * len(ts_list))
    return pd.DataFrame(d)


class ProfitLockTest(unittest.TestCase):
    def setUp(self):
        self.e = _end(10, 1)
        self.setups = pd.DataFrame([{"setup_id": "X|1|CE", "strike_offset": 0, "entered": True, "entry_ts_ms": self.e,
                                     "entry_price": 100.0, "side": "CE", "symbol": "X", "date": str(DAY)}])
        # up to 160, then 145 (lock leg's 8 % trail hit, runner's 12 % not), then 120 (runner out)
        self.paths = _path([(self.e, 99.0, 100.0), (_end(10, 2), 150.0, 160.0), (_end(10, 3), 145.0, 145.0),
                            (_end(10, 4), 120.0, 120.0)])

    def run_pl(self, bull):
        ctx = _ctx([self.e - 60_000 + i * 60_000 for i in range(6)], bull)
        prob = []
        lab, res = L.label_symbol(self.setups, self.paths, L.parse("SL15_T10:15:10:0"), 100, L.load_rates(),
                                  base="SL15_T10", context=ctx, extra=L.EXTRA_POLICIES, prob_rows=prob)
        return lab, {r.policy: r for r in res}, prob

    def test_runner_stays_while_trend_strong(self):
        lab, res, prob = self.run_pl(bull=4)
        pl = res["PROFIT_LOCK"]
        self.assertEqual(pl.qty, 200.0)                                   # 2-lot unit
        self.assertEqual(len(pl.legs), 2)
        self.assertLess(pl.legs[0].exit_ts_ms, pl.legs[1].exit_ts_ms)     # lock leg first, runner later
        self.assertEqual({x.qty for x in pl.legs}, {100.0})
        self.assertEqual(lab["net_rs__PROFIT_LOCK"].iloc[0], pl.net_pnl)
        self.assertEqual({p["policy"] for p in prob}, {"SL15_T10", "PROFIT_LOCK"})

    def test_weak_trend_both_legs_tight(self):
        _, res, _ = self.run_pl(bull=1)
        legs = res["PROFIT_LOCK"].legs
        self.assertEqual(legs[0].exit_ts_ms, legs[1].exit_ts_ms)

    def test_rupees_per_lot_and_fair_costs(self):
        _, res, _ = self.run_pl(bull=4)
        cost = L.cost_fn_for(L.load_rates())
        pts = L.with_trend(L.path_points(self.paths, 0.5), Context(_ctx([self.e + i * 60_000 for i in range(-1, 5)], 4)),
                           "CE")
        tp = TradePath("t", 100.0, self.e - 59_999, 200.0, 100.0, pts, time_stop_ms=_end(11, 1))
        raw = replay(tp, L.EXTRA_POLICIES[0], 0.0, L.two_lot_cost(cost))
        self.assertAlmostEqual(res["PROFIT_LOCK"].net_pnl, round(raw.net_pnl / 2, 2), places=2)
        # buying 2 lots costs the same as two 1-lot buys
        self.assertAlmostEqual(L.two_lot_cost(cost)("BUY", 20_000, 1), 2 * cost("BUY", 10_000, 1), delta=0.02)

    def test_trend_is_causal(self):
        ctx = Context(pd.concat([_ctx([_end(10, 1)], 0), _ctx([_end(10, 2)], 4)], ignore_index=True))
        pts = L.with_trend([L.PathPoint(_end(10, 2) - 30_000, 100.0), L.PathPoint(_end(10, 2), 100.0)], ctx, "CE")
        self.assertEqual([p.strong for p in pts], [False, True])         # the 10:02 bar counts only once closed


class EstimateTest(unittest.TestCase):
    def test_vectorised_equals_live_estimate(self):
        rnd = random.Random(7)
        rows, dicts = [], []
        for i in range(250):
            reach = {f"{m:g}": int(rnd.random() < 0.3 / (k + 1)) for k, m in enumerate(X.MILESTONES)}
            before = {f"{m:g}": int(rnd.random() < 0.25 / (k + 1)) for k, m in enumerate(X.MILESTONES)}
            meaningful = int(rnd.random() < 0.3)
            d = {"hit_fixed_stop": int(rnd.random() < 0.2), "reach": reach, "before_stop": before,
                 "meaningful_profit": meaningful, "reversal": meaningful * int(rnd.random() < .5),
                 "preserved": meaningful * int(rnd.random() < .5), "exceptional": int(rnd.random() < .02),
                 "net_pct": rnd.gauss(-3, 15), "net_pnl": rnd.gauss(-100, 500), "path_max_pct": rnd.uniform(0, 150),
                 "censored": int(rnd.random() < .05)}
            dicts.append(d)
            row = {k: v for k, v in d.items() if k not in ("reach", "before_stop")}
            row.update({f"reach_{int(m)}": reach[f"{m:g}"] for m in X.MILESTONES})
            row.update({f"before_{int(m)}": before[f"{m:g}"] for m in X.MILESTONES})
            rows.append(row)
        live = estimate(dicts, X.MILESTONES, 30)
        ours = X.estimate_frame(pd.DataFrame(rows), 30)
        self.assertEqual(set(live), set(ours))
        for k in live:
            if isinstance(live[k], float):
                self.assertAlmostEqual(live[k], ours[k], places=3, msg=k)
            else:
                self.assertEqual(live[k], ours[k], msg=k)

    def test_buckets_and_calibration_use_earlier_trades(self):
        n = 400
        df = pd.DataFrame({"entry_ts_ms": np.arange(n), "before_40": [1] * 280 + [0] * 120,
                           "hit_fixed_stop": 0, "reach_20": 0})
        ctx = pd.DataFrame({"side": ["CE", "PE"] * (n // 2)})
        rows = X.calibration_rows(df, ctx, ["side"], 30, targets=("before_40",))
        self.assertEqual(rows[0]["train_rate"], 1.0)                      # first 280 only
        self.assertEqual(rows[0]["test_rate"], 0.0)
        names = [b for b, _ in X.buckets(ctx.assign(x="UNKNOWN"), ["side", "x"], 100)]
        self.assertEqual(names, ["ALL", "side=CE", "side=PE"])             # UNKNOWN never a bucket


class MarketContextTest(unittest.TestCase):
    def bars(self, day, closes, start=(9, 16)):
        t0 = dt.datetime(day.year, day.month, day.day, *start, tzinfo=IST)
        return pd.DataFrame({"ts_ms": [int((t0 + dt.timedelta(minutes=i)).timestamp() * 1000) for i in range(len(closes))],
                             "c": closes})

    def test_return_vs_previous_session_close(self):
        d1, d2 = DAY, DAY + dt.timedelta(days=1)
        r = MC.stock_returns(pd.concat([self.bars(d1, [100, 110]), self.bars(d2, [121, 99])]))
        self.assertEqual(len(r), 2)                                       # day 1 has no previous close
        self.assertAlmostEqual(r["ret"].iloc[0], 0.1)

    def test_breadth_and_no_lookahead(self):
        d1, d2 = DAY, DAY + dt.timedelta(days=1)
        a = MC.stock_returns(pd.concat([self.bars(d1, [100]), self.bars(d2, [101, 102, 90])]))
        b = MC.stock_returns(pd.concat([self.bars(d1, [100]), self.bars(d2, [99], start=(9, 17))]))
        m = MC.market_minutes({"A": a, "B": b}, {"A": "BANK", "B": "BANK"})
        self.assertEqual(m["n"].tolist(), [1, 2, 2])                      # B counts from its first bar
        self.assertEqual(m["adv_pct"].tolist(), [100.0, 50.0, 0.0])
        entry = pd.DataFrame([{"symbol": "A", "side": "CE", "date": str(d2), "decision_ts_ms": int(m["ts_ms"].iloc[1])}])
        got = MC.attach_market(entry, m, None, {"A": "BANK"})
        self.assertEqual(got["adv_pct"].iloc[0], 50.0)
        self.assertEqual(got["sector_adv_pct"].iloc[0], 50.0)
        future = m.copy()
        future.loc[2, "adv_pct"] = 999.0                                  # a later minute changes nothing
        self.assertEqual(MC.attach_market(entry, future, None, {})["adv_pct"].iloc[0], 50.0)
        early = entry.assign(decision_ts_ms=int(m["ts_ms"].iloc[0]) - 1)  # before any bar of the day closed
        self.assertTrue(pd.isna(MC.attach_market(early, m, None, {})["adv_pct"].iloc[0]))

    def test_vol_regime_uses_previous_sessions(self):
        days = [DAY + dt.timedelta(days=i) for i in range(80)]
        rnd = np.random.default_rng(1)
        closes = 100 * np.exp(np.cumsum(rnd.normal(0, 0.01, len(days))))
        df = pd.concat([self.bars(d, [c]) for d, c in zip(days, closes)], ignore_index=True)
        v1 = MC.vol_regimes(df)
        df2 = df.copy()
        df2.loc[60, "c"] *= 1.5                                          # a shock ON day 60
        v2 = MC.vol_regimes(df2)
        self.assertTrue(np.allclose(v1["rv20"][:61].fillna(-1), v2["rv20"][:61].fillna(-1)))  # day 60 unchanged
        self.assertNotAlmostEqual(v1["rv20"].iloc[61], v2["rv20"].iloc[61])
        self.assertIn("UNKNOWN", set(v1["vol_regime"][:30]))
        self.assertTrue(set(v1["vol_regime"][65:]) <= {"LOW", "NORMAL", "HIGH"})

    def test_entry_context_aligned_with_side(self):
        e = pd.DataFrame({"side": ["CE", "PE"], "strike_offset": [0, 1], "dte": [2, 15], "minute_of_day": [10, 300],
                          "st_30m": ["bullish", "bearish"], "st_10m": ["bullish", "bearish"],
                          "st_5m": ["bullish", "bearish"], "st_1m": ["bearish", "bearish"],
                          "adv_pct": [70.0, 70.0], "ew_ret_pct": [0.5, 0.5], "sector_adv_pct": [np.nan, 10.0],
                          "iv": [10.0, 50.0]})
        c = MC.entry_context(e, {"iv_level": [20.0, 40.0]})
        self.assertEqual(c["breadth"].tolist(), ["WITH", "AGAINST"])
        self.assertEqual(c["market_dir"].tolist(), ["WITH", "AGAINST"])
        self.assertEqual(c["sector_breadth"].tolist(), ["UNKNOWN", "WITH"])
        self.assertEqual(c["trend"].tolist(), ["MODERATE", "STRONG"])
        self.assertEqual(c["strike"].tolist(), ["ATM", "OTM"])
        self.assertEqual(c["dte"].tolist(), ["0-3", "11+"])
        self.assertEqual(c["time_of_day"].tolist(), ["OPEN", "LATE"])
        self.assertEqual(c["iv_level"].tolist(), ["LOW", "HIGH"])
        self.assertEqual(c["oi_change"].tolist(), ["UNKNOWN", "UNKNOWN"])  # no development cuts -> unknown


class FinalPeriodTest(unittest.TestCase):
    def R(self, tid, pct):
        return L.SlimResult(tid, "p", 0, pct, pct, pct, 0, 0, None, False, "")

    def test_confirm_and_status(self):
        base = [self.R(i, 0.0) for i in range(40)]
        good = [self.R(i, 1.0 + (i % 3) * 0.1) for i in range(40)]
        bad = [self.R(i, -1.0 - (i % 3) * 0.1) for i in range(40)]
        self.assertEqual(X.confirm_final(good, base, 30)["result"], "CONFIRMED")
        self.assertEqual(X.confirm_final(bad, base, 30)["result"], "REVERSED")
        self.assertEqual(X.confirm_final(good[:10], base, 30)["result"], "TOO_FEW")
        self.assertEqual(X.final_status("VALIDATED", {"result": "CONFIRMED"}), ("VALIDATED", "paper test"))
        self.assertEqual(X.final_status("VALIDATED", {"result": "NOT_CONFIRMED"})[0], "INSUFFICIENT_EVIDENCE")
        self.assertEqual(X.final_status("VALIDATED", {"result": "REVERSED"})[0], "REJECTED")
        self.assertEqual(X.final_status("REJECTED", None)[0], "REJECTED")

    def test_default_period_and_lock(self):
        import phase2b_exit_learning as P
        d = pd.Series(["2026-08-26", "2026-09-10", "2026-10-01", "2026-11-23"])
        self.assertEqual(P.default_final_from(d), "2026-11-01")
        months = pd.Series([f"{y}-{m:02d}-15" for y in (2025, 2026) for m in range(1, 13)])
        self.assertEqual(P.default_final_from(months), "2026-10-01")         # 24 months -> last 3
        self.assertEqual(P.default_final_from(pd.Series(["2026-11-02"])), "")
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(P, "RUNS", Path(tmp)):
            self.assertTrue(P.record_final_look("2026-10-01", "aaa", "r1")["untouched"])
            self.assertTrue(P.record_final_look("2026-10-01", "aaa", "r2")["untouched"])   # same settings re-run
            lock = P.record_final_look("2026-10-01", "bbb", "r3")
            self.assertFalse(lock["untouched"])
            self.assertEqual(lock["first_look_run"], "r1")
            self.assertTrue(P.record_final_look("2026-11-01", "bbb", "r4")["untouched"])   # new period, new lock


class EvidenceTest(unittest.TestCase):
    def test_separate_file_live_schema_never_applied(self):
        v = {"entry_scope": "ALL", "bucket": "trend=STRONG", "candidate": "B", "baseline": "ADAPTIVE_TSL",
             "status": "VALIDATED", "dev_status": "VALIDATED", "action": "paper test", "evidence_strength": "sufficient",
             "sample_size": 100, "holdout_n": 30, "expected_net_benefit_pct": 1.2, "drawdown_impact_pct": 0.1,
             "text": "For setup scope ...", "final": {"result": "CONFIRMED"}, "walk_forward": {}, "uncertainty": {}}
        est = {"policy": "B", "entry_scope": "ALL", "bucket": "ALL", "n": 100, "expected_net_pct": -1.0,
               "expected_net_pnl": -50.0, "censored": 0, "p_before_40": float("nan")}
        q = pd.DataFrame([{"symbol": "TCS", "opt_expiries": 0, "eq_short_days": 2, "opt_traded_pct": None,
                           "opt_greeks_missing_pct": None}])
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "journal" / "backtest_evidence.sqlite3"
            run = {"run_id": "r1", "created_ms": 1, "bucket_fields": ["trend"], "settings": {}, "dataset": {},
                   "manifest_path": "data/runs/r1/manifest.json"}
            counts = EV.write(p, run, [v], [est], q, ["note"], {"B": {"name": "B"}})
            self.assertEqual(counts["parameter_recommendations"], 1)
            self.assertEqual(counts["journal_data_quality"], 3)               # NO_OPTIONS, SHORT_SESSIONS, note
            con = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
            rec = con.execute("SELECT status, applied, evidence_json FROM parameter_recommendations").fetchone()
            self.assertEqual(rec[:2], ("VALIDATED", 0))
            self.assertEqual(json.loads(rec[2])["source"], EV.SOURCE)
            agg = con.execute("SELECT trade_id, flags, hypothetical FROM counterfactual_exit_results").fetchone()
            self.assertEqual(agg, ("AGG|ALL|ALL", "AGGREGATE", 1))
            self.assertEqual(con.execute("SELECT kind FROM model_versions").fetchone()[0], EV.KIND)
            con.close()
            rw = sqlite3.connect(str(p))
            with self.assertRaises(sqlite3.IntegrityError):
                rw.execute("UPDATE parameter_recommendations SET applied = 1")
            rw.close()
            EV.write(p, dict(run, run_id="r2"), [], [], None, [], {})          # rebuilt, not appended
            con = sqlite3.connect(str(p))
            self.assertEqual(con.execute("SELECT COUNT(*) FROM parameter_recommendations").fetchone()[0], 0)
            con.close()


if __name__ == "__main__":
    unittest.main()
