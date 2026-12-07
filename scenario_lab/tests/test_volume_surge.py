import datetime as dt
import unittest

import pandas as pd

from lab import live_code  # noqa: F401
from lab.volume_surge import add_session_columns, avg_volume, classify, forward_returns
from lab.live_code import IST


def _bars(sessions: int, vol_of) -> pd.DataFrame:
    rows = []
    for d in range(sessions):
        day = dt.date(2025, 3, 3) + dt.timedelta(days=d)
        t0 = dt.datetime.combine(day, dt.time(9, 15, 59, 999000), IST)
        for m in range(375):
            ts = int((t0 + dt.timedelta(minutes=m)).timestamp() * 1000)
            rows.append((ts, 100.0, 101.0, 99.0, 100.8, float(vol_of(d, m))))
    return add_session_columns(pd.DataFrame(rows, columns=["ts_ms", "o", "h", "l", "c", "v"]))


class TodAverage(unittest.TestCase):
    def test_uses_previous_sessions_only(self):
        df = _bars(4, lambda d, m: (d + 1) * 100 + m)
        avg = avg_volume(df, {"method": "tod", "lookback_sessions": 2, "min_sessions": 2})
        s = df["session"].unique()
        self.assertTrue(avg[df["session"] == s[1]].isna().all())  # only 1 prior session
        row = df[(df["session"] == s[3]) & (df["minute"] == 7)].index[0]
        self.assertEqual(avg[row], ((200 + 7) + (300 + 7)) / 2)   # sessions 2 and 3, not 4

    def test_opening_bar_not_surge_vs_tod(self):
        # every open is 5x the rest of the day: rolling flags it, tod does not
        df = _bars(4, lambda d, m: 1000 if m == 0 else 200)
        last_open = df[(df["session"] == df["session"].max()) & (df["minute"] == 0)].index[0]
        roll = classify(df, avg_volume(df, {"method": "rolling", "window": 20}), 2.0)
        tod = classify(df, avg_volume(df, {"method": "tod", "lookback_sessions": 3, "min_sessions": 3}), 2.0)
        self.assertEqual(roll[last_open], "Strong Bullish Volume")
        self.assertEqual(tod[last_open], "Bullish Volume")


class Threshold(unittest.TestCase):
    def test_threshold_boundary(self):
        df = _bars(1, lambda d, m: 100)
        avg = pd.Series([40.0] * len(df), index=df.index)  # v/avg = 2.5
        self.assertEqual(classify(df, avg, 2.0).iloc[0], "Strong Bullish Volume")
        self.assertEqual(classify(df, avg, 3.0).iloc[0], "Bullish Volume")


class Forward(unittest.TestCase):
    def test_no_cross_session(self):
        df = _bars(2, lambda d, m: 100)
        f = forward_returns(df, [5])
        last = df[df["session"] == df["session"].min()].index[-1]
        self.assertTrue(pd.isna(f.loc[last, "fwd5"]))


if __name__ == "__main__":
    unittest.main()
