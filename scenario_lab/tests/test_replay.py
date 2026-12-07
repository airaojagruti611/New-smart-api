"""Phase 1 replay: entry rules, no forward-filled fills, and no look-ahead (step 1.7)."""

import datetime as dt
import unittest
from pathlib import Path

import pandas as pd

from lab import live_code  # noqa: F401
from lab import replay
from lab.replay import OptionBook, atm_strike, entry_bar, option_features, pick_book, strike_for
from lab.live_code import IST

DATA = live_code.DATA_DIR
REAL = DATA / "options" / "tf=1m" / "symbol=HDFCBANK" / "expiry=2026-10-27.parquet"
FEATURE_COLS = ["spot", "prev_close", "level", "signal_strength", "st_bias", "st_30m", "st_10m", "st_5m", "st_1m",
                "ema_state", "htf_bias", "volume_signal", "volume_surge", "day_range_pct_so_far", "strike",
                "contract", "opt_last", "iv", "delta", "oi", "oi_chg_15m_pct", "opt_vol_15m", "traded_share_15m"]


def _end(h, m, day=dt.date(2026, 10, 5)):
    return int(dt.datetime(day.year, day.month, day.day, h, m, tzinfo=IST).timestamp() * 1000) + 59_999


def _contract(rows):
    return pd.DataFrame([{"ts_ms": t, "o": px, "h": px, "l": px, "c": px, "v": v, "traded": v > 0, "oi": 100.0,
                          "iv": 30.0, "delta": 0.5, "gamma": 0.01, "theta": -0.1, "vega": 0.1} for t, px, v in rows])


class EntryTest(unittest.TestCase):
    def test_next_traded_bar_only(self):
        d = _end(10, 0)
        g = _contract([(d, 10.0, 5), (_end(10, 1), 10.5, 0), (_end(10, 2), 11.0, 3), (_end(10, 3), 12.0, 3)])
        self.assertEqual(entry_bar(g, d)["ts_ms"], _end(10, 2))          # 10:01 was forward-filled
        g2 = _contract([(d, 10.0, 5), (_end(10, 1), 10.5, 0), (_end(10, 2), 11.0, 0), (_end(10, 3), 12.0, 3)])
        self.assertIsNone(entry_bar(g2, d))                                # nothing traded within 2 min
        self.assertIsNone(entry_bar(_contract([(d, 10.0, 5)]), d))        # the decision bar itself is never used

    def test_features_only_use_the_past(self):
        d = _end(10, 0)
        g = _contract([(_end(9, 50), 9.0, 1), (d, 10.0, 5), (_end(10, 1), 99.0, 5)])
        f = option_features(g, d)
        self.assertEqual((f["opt_last"], f["opt_vol_15m"]), (10.0, 6.0))

    def test_strikes(self):
        self.assertEqual(atm_strike(717.4, 10.0), 720.0)
        self.assertEqual((strike_for(720.0, 10.0, 1, "CE"), strike_for(720.0, 10.0, 1, "PE")), (730.0, 710.0))
        self.assertEqual(strike_for(720.0, 10.0, -2, "CE"), 700.0)

    def test_pick_book_needs_the_day(self):
        b1 = OptionBook(dt.date(2026, 10, 27), 10.0, {}, {}, frozenset({dt.date(2026, 10, 5)}))
        b2 = OptionBook(dt.date(2026, 11, 24), 10.0, {}, {}, frozenset({dt.date(2026, 10, 28)}))
        self.assertIs(pick_book([b2, b1], dt.date(2026, 10, 5)), b1)
        self.assertIs(pick_book([b1, b2], dt.date(2026, 10, 28)), b2)
        self.assertIsNone(pick_book([b1], dt.date(2026, 10, 6)))


@unittest.skipUnless(REAL.exists(), "needs curated HDFCBANK sample (curate_fyers.py)")
class NoLookAheadTest(unittest.TestCase):
    """Cut every input at the decision bar: the setup's features must not change."""

    @classmethod
    def setUpClass(cls):
        from lab import store
        cls.m1 = store.load("1m", "HDFCBANK")
        cls.d1 = store.load("1d", "HDFCBANK")
        cls.opt = pd.read_parquet(REAL)
        book = OptionBook.from_frame("2026-10-27", cls.opt)
        cls.days = sorted(book.days)[:6]
        cls.full, _ = replay.replay_symbol("HDFCBANK", cls.m1, cls.d1, [book], days=cls.days)

    def test_truncated_inputs_give_identical_features(self):
        self.assertFalse(self.full.empty)
        checked = 0
        for sid in self.full["setup_id"].unique()[:8]:
            t = int(sid.split("|")[1])
            book = OptionBook.from_frame("2026-10-27", self.opt[self.opt["ts_ms"] <= t])
            cut, _ = replay.replay_symbol("HDFCBANK", self.m1[self.m1["ts_ms"] <= t], self.d1, [book],
                                          days=self.days)
            a = self.full[self.full["setup_id"] == sid].set_index("strike_offset")[FEATURE_COLS]
            b = cut[cut["setup_id"] == sid].set_index("strike_offset")[FEATURE_COLS]
            self.assertEqual(len(b), len(a), sid)
            pd.testing.assert_frame_equal(a, b, check_dtype=False, obj=sid)
            checked += 1
        self.assertGreater(checked, 0)

    def test_lazy_book_and_paths_sink_match_eager(self):
        import tempfile
        from lab.replay import LazyBook
        book = OptionBook.from_frame("2026-10-27", self.opt)
        a_set, a_path = replay.replay_symbol("HDFCBANK", self.m1, self.d1, [book], days=self.days)
        with tempfile.TemporaryDirectory() as td:
            f = Path(td) / "expiry=2026-10-27.parquet"
            self.opt.to_parquet(f, index=False)
            lazy = LazyBook.from_path(f)
            self.assertEqual(lazy.days, book.days)
            chunks = []
            b_set, b_path = replay.replay_symbol("HDFCBANK", self.m1, self.d1, [lazy], days=self.days,
                                                 paths_sink=chunks.append)
        self.assertTrue(b_path.empty)
        pd.testing.assert_frame_equal(a_set, b_set)
        pd.testing.assert_frame_equal(a_path, pd.concat(chunks, ignore_index=True))

    def test_daily_inputs_exclude_the_session(self):
        # adding a fake huge daily bar ON the session date must not change pivots / HTF
        day = self.days[-1]
        fake = self.d1.copy()
        ts = int(dt.datetime(day.year, day.month, day.day, 15, 29, 59, 999000, tzinfo=IST).timestamp() * 1000)
        fake = pd.concat([fake[fake["ts_ms"] != ts], pd.DataFrame([{"ts_ms": ts, "o": 1, "h": 9999, "l": 1, "c": 9999,
                                                                     "v": 1}])]).sort_values("ts_ms")
        book = OptionBook.from_frame("2026-10-27", self.opt)
        a, _ = replay.replay_symbol("HDFCBANK", self.m1, self.d1, [book], days=[day])
        b, _ = replay.replay_symbol("HDFCBANK", self.m1, fake, [book], days=[day])
        pd.testing.assert_frame_equal(a.reset_index(drop=True), b.reset_index(drop=True))


if __name__ == "__main__":
    unittest.main()
