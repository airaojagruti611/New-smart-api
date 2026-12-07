"""Phase 2 adaptive trailing-stop replay (live Module 18 on Fyers paths) + Phase 1 minute context."""

import datetime as dt
import unittest
from pathlib import Path

import pandas as pd

from lab import live_code  # noqa: F401
from lab import labels as L
from lab.adaptive import ADAPTIVE_POLICIES, AdaptivePolicy, Context, greeks_points, replay_adaptive
from lab.live_code import IST

REAL = live_code.DATA_DIR / "options" / "tf=1m" / "symbol=HDFCBANK" / "expiry=2026-10-27.parquet"


def _end(h, m, day=dt.date(2026, 10, 5)):
    return int(dt.datetime(day.year, day.month, day.day, h, m, tzinfo=IST).timestamp() * 1000) + 59_999


def _ctx(minutes):
    return pd.DataFrame([{"ts_ms": _end(10, m), "und_c": 2000.0, "bar_range_pct": 0.05, "atr_pct": 0.06,
                          "st_bull": 4, "st_bear": 0, "st_total": 4, "ema9": 2004.0, "ema26": 2000.0,
                          "swing_lo": 1990.0, "swing_hi": 2008.0, "day_hi": 2010.0, "day_lo": 1980.0}
                         for m in minutes])


def _path(rows):
    return pd.DataFrame([{"ts_ms": t, "o": c, "h": c, "l": lo, "c": c, "v": 1, "traded": True, "iv": 30.0,
                          "delta": .5, "gamma": 0.001} for t, lo, c in rows])


class ContextTest(unittest.TestCase):
    def test_lookup_is_causal(self):
        c = Context(_ctx([0, 1, 2]))
        self.assertIsNone(c.at(_end(9, 59)))
        self.assertEqual(c.at(_end(10, 1))["und_c"], 2000.0)
        self.assertEqual(Context(_ctx([0, 5])).at(_end(10, 4))["und_c"], 2000.0)   # last CLOSED bar (10:00)

    def test_greeks_low_uses_previous_minute(self):
        p = _path([(_end(10, 1), 99.0, 100.0), (_end(10, 2), 99.0, 100.0)])
        p.loc[1, "delta"] = 0.9
        g = greeks_points(p)
        self.assertEqual(g[_end(10, 2) - 30_000]["delta"], 0.5)
        self.assertEqual(g[_end(10, 2)]["delta"], 0.9)


class AdaptiveReplayTest(unittest.TestCase):
    def _row(self, entry=100.0):
        return pd.Series({"setup_id": "X|1|CE", "strike_offset": 0, "entered": True, "entry_ts_ms": _end(10, 1),
                          "entry_price": entry, "side": "CE", "symbol": "X", "date": "2026-10-05", "dte": 10,
                          "contract": "X26OCT2000CE", "pivot_P": 1995.0, "pivot_R1": 2020.0, "pivot_S1": 1980.0})

    def test_trails_then_exits_and_costs(self):
        rows = [(_end(10, 1), 100.0, 100.0), (_end(10, 2), 120.0, 130.0), (_end(10, 3), 90.0, 95.0)]
        pts = L.path_points(_path(rows), 0.0)
        res = replay_adaptive("t", self._row(), pts, greeks_points(_path(rows)), Context(_ctx(range(0, 5))),
                              ADAPTIVE_POLICIES[0], 100, _end(11, 1), _end(15, 20) - 59_999,
                              L.cost_fn_for(L.load_rates()))
        self.assertEqual(res.exit_reason, "TRAILING_STOP")
        self.assertEqual(res.exit_px, 89.95)                      # the 10:03 low (minus 1 tick) after the trail
        self.assertLess(res.net_pnl, res.gross_pnl)               # charges included

    def test_fixed_stop_before_activation(self):
        rows = [(_end(10, 1), 100.0, 100.0), (_end(10, 2), 80.0, 82.0)]
        res = replay_adaptive("t", self._row(), L.path_points(_path(rows), 0.0), greeks_points(_path(rows)),
                              Context(_ctx(range(0, 5))), AdaptivePolicy("A", False), 100, _end(11, 1),
                              _end(15, 20) - 59_999)
        self.assertEqual((res.exit_reason, res.exit_px), ("FIXED_SL", 79.95))                  # low minus the 1-tick minimum spread

    def test_time_stop(self):
        rows = [(_end(10, m), 100.0, 101.0) for m in range(1, 8)]
        res = replay_adaptive("t", self._row(), L.path_points(_path(rows), 0.0), greeks_points(_path(rows)),
                              Context(_ctx(range(0, 10))), ADAPTIVE_POLICIES[1], 100, _end(10, 4),
                              _end(15, 20) - 59_999)
        self.assertEqual(res.exit_reason, "TIME")

    def test_label_symbol_adds_adaptive_columns(self):
        rows = [(_end(10, 1), 99.0, 100.0), (_end(10, 2), 100.0, 130.0), (_end(10, 3), 80.0, 82.0)]
        paths = _path(rows)
        paths.insert(0, "strike_offset", 0)
        paths.insert(0, "setup_id", "X|1|CE")
        setups = pd.DataFrame([self._row()])
        lab, res = L.label_symbol(setups, paths, L.parse("A:15:10:0"), 100, L.load_rates(), base="A",
                                  adaptive=ADAPTIVE_POLICIES, context=_ctx(range(0, 5)))
        for ap in ADAPTIVE_POLICIES:
            self.assertIn(f"net_pct__{ap.name}", lab.columns)
        self.assertEqual(sorted({r.policy for r in res}), ["A", "ADAPTIVE_TSL", "ADAPTIVE_TSL_V2"])
        table, vals = L.policy_report(res, list(L.parse("A:15:10:0")) + list(ADAPTIVE_POLICIES), "A", min_holdout=1)
        self.assertEqual(list(table["policy"]), ["A", "ADAPTIVE_TSL", "ADAPTIVE_TSL_V2"])
        self.assertEqual(len(vals), 2)


@unittest.skipUnless(REAL.exists(), "needs curated HDFCBANK sample (curate_fyers.py)")
class ContextNoLookAheadTest(unittest.TestCase):
    def test_truncated_series_gives_identical_context(self):
        from lab import store
        from lab.replay import IndicatorState, to_candles
        m1 = store.load("1m", "HDFCBANK").sort_values("ts_ms")
        full = IndicatorState(to_candles(m1)).context_frame()
        for cut in (len(m1) // 3, len(m1) // 2, len(m1) - 7):
            part = IndicatorState(to_candles(m1.iloc[:cut])).context_frame()
            pd.testing.assert_frame_equal(full.iloc[:cut].reset_index(drop=True), part.reset_index(drop=True),
                                          check_exact=False, rtol=1e-9)


if __name__ == "__main__":
    unittest.main()
