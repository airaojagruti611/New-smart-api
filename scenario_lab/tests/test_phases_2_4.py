"""Phases 2-4b + scorer: conservative fills, no peeking across months, portfolio rules, model round-trip."""

import datetime as dt
import importlib.util
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from lab import live_code  # noqa: F401
from lab import labels as L
from lab.ai_score import drift_status
from lab.backtest import BTConfig, simulate, thresholds
from lab.features import FEATURES, atr14_pct_by_date, build
from lab.live_code import IST

HAS_ML = importlib.util.find_spec("lightgbm") is not None and importlib.util.find_spec("sklearn") is not None


def _end(h, m, day=dt.date(2026, 10, 5)):
    return int(dt.datetime(day.year, day.month, day.day, h, m, tzinfo=IST).timestamp() * 1000) + 59_999


def _path(rows):
    return pd.DataFrame([{"ts_ms": t, "o": c, "h": c, "l": lo, "c": c, "v": 1, "traded": tr, "iv": 30, "delta": .5}
                         for t, lo, c, tr in rows])


class LabelTest(unittest.TestCase):
    def test_points_low_then_close_and_skip_untraded(self):
        pts = L.path_points(_path([(_end(10, 1), 90.0, 100.0, True), (_end(10, 2), 50.0, 60.0, False)]), 0.5)
        self.assertEqual(len(pts), 2)                                   # untraded minute dropped
        self.assertLess(pts[0].ts_ms, pts[1].ts_ms)
        self.assertEqual((pts[0].bid, pts[1].bid), (89.55, 99.5))       # low first, both minus half-spread

    def test_milestone_needs_target_before_stop(self):
        P = L.PathPoint
        up_first = [P(1, 125.0), P(2, 80.0)]
        stop_first = [P(1, 80.0), P(2, 150.0)]
        self.assertTrue(L.milestone_labels(up_first, 100.0, 15, 10)["reach_20_before_stop"])
        m = L.milestone_labels(stop_first, 100.0, 15, 10)
        self.assertFalse(m["reach_20_before_stop"])
        self.assertEqual((m["mfe_pct"], m["mae_pct"], m["hit_stop"]), (50.0, -20.0, True))

    def test_label_symbol_end_to_end(self):
        e = _end(10, 1)
        setups = pd.DataFrame([{"setup_id": "X|1|CE", "strike_offset": 0, "entered": True, "entry_ts_ms": e,
                                "entry_price": 100.0, "side": "CE", "symbol": "X", "date": "2026-10-05"}])
        paths = _path([(e, 99.0, 100.0, True), (_end(10, 2), 100.0, 130.0, True), (_end(10, 3), 80.0, 82.0, True)])
        paths.insert(0, "strike_offset", 0)
        paths.insert(0, "setup_id", "X|1|CE")
        pols = L.parse("A:15:10:0;B:15:-:0:20")
        lab, res = L.label_symbol(setups, paths, pols, 100, L.load_rates(), base="A")
        self.assertEqual(len(lab), 1)
        self.assertEqual(lab["exit_reason__B"].iloc[0], "TARGET")
        self.assertEqual(lab["exit_reason__A"].iloc[0], "TRAILING_STOP")   # trails off 130*0.995, exits at the 80 low
        self.assertLess(lab["net_rs__A"].iloc[0], (lab["net_pct__A"].iloc[0] / 100 * 100 * 100) + 1)  # costs included
        self.assertEqual(len(res), 2)
        # Phase 2 workers save slim results; the per-rule report from them must equal the in-memory one
        t1, v1 = L.policy_report(res, pols, "A", min_holdout=1)
        df = L.results_frame(res)
        t2, v2 = L.policy_report([], pols, "A", min_holdout=1,
                                 loader=lambda n: L.results_from_frame(df[df["policy"] == n]))
        pd.testing.assert_frame_equal(t1, t2)
        self.assertEqual([v["text"] for v in v1], [v["text"] for v in v2])

    def test_paths_writer_round_trip(self):
        import tempfile
        from pathlib import Path
        from replay_fyers import PathsWriter
        with tempfile.TemporaryDirectory() as td:
            f = Path(td) / "paths.parquet"
            w = PathsWriter(f)
            w.write(pd.DataFrame())                                       # an expiry with no entries
            w.write(pd.DataFrame({"setup_id": ["S"], "strike_offset": [0], "ts_ms": [1], "o": [1.0], "h": [1.0],
                                  "l": [1.0], "c": [1.0], "v": [0], "traded": [None], "iv": [None], "delta": [0.5]}))
            w.close()
            back = pd.read_parquet(f)
            self.assertEqual(len(back), 1)
            self.assertEqual(w.rows, 1)
            self.assertFalse(bool(back["traded"].iloc[0]))
            e = Path(td) / "empty.parquet"
            PathsWriter(e).close()
            self.assertEqual(len(pd.read_parquet(e)), 0)                  # a stock with no entries still reads


class FeatureTest(unittest.TestCase):
    def test_atr_uses_only_previous_days(self):
        days = [dt.date(2026, 10, d) for d in range(1, 20)]
        d = pd.DataFrame({"ts_ms": [_end(15, 29, x) for x in days], "o": 100.0, "h": 101.0, "l": 99.0, "c": 100.0, "v": 1})
        a = atr14_pct_by_date(d)
        self.assertNotIn("2026-10-14", a)                                # only 13 prior days
        self.assertIn("2026-10-15", a)
        d2 = d.copy()
        d2.loc[d2.index[-1], "h"] = 500.0                                # huge bar on the last day
        self.assertEqual(atr14_pct_by_date(d2)["2026-10-19"], a["2026-10-19"])   # does not change that day

    def test_build_columns(self):
        x = build(pd.DataFrame([{"symbol": "X", "date": "2026-10-05", "side": "CE", "delta": -0.4, "opt_last": 10.0,
                                 "theta": -0.5, "spot": 100.0, "entry_price_raw": 10.0, "lot_size": 100}]), sectors={})
        self.assertEqual(list(x.columns), FEATURES)
        self.assertEqual((x["abs_delta"].iloc[0], x["theta_pct"].iloc[0], x["premium_pct"].iloc[0]), (0.4, 5.0, 10.0))


class BacktestTest(unittest.TestCase):
    def _t(self, i, sym, entry, exit_, net, date="2026-10-05"):
        return {"trade_id": f"t{i}", "symbol": sym, "date": date, "month": date[:7], "entry_ts_ms": entry,
                "exit_ts": exit_, "strike_offset": 0, "entry_price": 10.0, "lot_size": 100, "net_rs": net, "net_pct": 1.0}

    def test_portfolio_rules(self):
        cfg = BTConfig(capital=100_000, max_open=2, daily_loss_pct=2.0)
        tr = pd.DataFrame([self._t(1, "A", 1, 100, -1500), self._t(2, "A", 2, 50, 10),   # same stock open
                           self._t(3, "B", 3, 10, -600), self._t(4, "C", 4, 9, 5),        # max_open = 2
                           self._t(5, "D", 200, 300, 7)])                                # after -2100 loss -> blocked
        taken, m = simulate(tr, cfg)
        self.assertEqual(list(taken["trade_id"]), ["t1", "t3"])
        self.assertEqual(m["trades"], 2)

    def test_thresholds_only_from_earlier_months(self):
        oos = pd.DataFrame({"month": ["2026-09"] * 60 + ["2026-10"] * 60,
                            "p": list(np.linspace(0, 1, 60)) + [5.0] * 60})
        th = thresholds(oos, "p", 0.3)
        self.assertNotIn("2026-09", th)                                  # no history yet
        self.assertLess(th["2026-10"], 1.0)                              # October's own 5.0s are not used


class DriftTest(unittest.TestCase):
    def test_levels(self):
        self.assertEqual(drift_status([0.6] * 10, [1] * 10)["status"], "INSUFFICIENT")
        self.assertEqual(drift_status([0.5] * 200, [1] * 100 + [0] * 100)["status"], "OK")
        self.assertEqual(drift_status([0.6] * 200, [1] * 100 + [0] * 100)["status"], "REDUCE")
        self.assertEqual(drift_status([0.8] * 200, [1] * 100 + [0] * 100)["confidence_multiplier"], 0.0)
        self.assertEqual(drift_status([0.2] * 200, [1] * 100 + [0] * 100)["status"], "OK")   # pessimism never acts


@unittest.skipUnless(HAS_ML, "needs scikit-learn + lightgbm (requirements-ai.txt)")
class ModelTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        rng = np.random.default_rng(1)
        n = 900
        months = np.repeat(["2026-07", "2026-08", "2026-09"], n // 3)
        df = pd.DataFrame({"symbol": "X", "date": [m + "-10" for m in months], "side": rng.choice(["CE", "PE"], n),
                           "strike_offset": rng.integers(-2, 3, n), "gate_htf_ok": rng.random(n) < .3,
                           "gate_volume_ok": rng.random(n) < .5, "iv": rng.normal(30, 5, n),
                           "minute_of_day": rng.integers(0, 340, n), "opt_last": 10.0, "spot": 100.0, "lot_size": 100})
        sig = (df["minute_of_day"] < 120).astype(float)
        df["y_win"] = rng.random(n) < 0.3 + 0.3 * sig
        df["y_net_pct"] = np.where(df["y_win"], 8.0, -6.0)
        df["trade_id"] = [f"t{i}" for i in range(n)]
        df["setup_id"] = df["trade_id"]
        df["entry_ts_ms"] = np.arange(n)
        cls.df, cls.x = df, build(df, sectors={})

    def test_walk_forward_never_trains_on_the_test_month(self):
        from lab.models import walk_forward
        oos = walk_forward(self.df, self.x, min_train_months=1)
        self.assertEqual(sorted(oos["month"].unique()), ["2026-08", "2026-09"])
        self.assertEqual(oos[oos["month"] == "2026-08"]["train_rows"].iloc[0], 300)
        self.assertEqual(oos[oos["month"] == "2026-09"]["train_rows"].iloc[0], 600)
        from lab.models import auc
        self.assertGreater(auc(oos["y_win"], oos["p_lgbm"]), 0.55)       # finds the planted edge (best possible ~0.65)

    def test_saved_model_scores_like_the_trained_one(self):
        from lab.ai_score import AIScorer
        from lab.models import lgbm_fit, save
        m = lgbm_fit(self.x, self.df["y_win"], self.df["y_net_pct"], self.df["date"].str[:7])
        with tempfile.TemporaryDirectory() as d:
            save(m, Path(d), {"model_version": "test"})
            s = AIScorer.load(d).score(self.df.head(20))
        raw, cal, net = m.predict(self.x.head(20))
        np.testing.assert_allclose(s["p_win_raw"], raw, rtol=1e-6)
        np.testing.assert_allclose(s["p_win"], cal, rtol=1e-6, atol=1e-9)
        np.testing.assert_allclose(s["pred_net_pct"], net, rtol=1e-6)
        self.assertEqual(len(s["top_reasons"].iloc[0]), 3)


if __name__ == "__main__":
    unittest.main()
