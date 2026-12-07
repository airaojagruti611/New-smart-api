"""HTF "dw_veto" mode: daily + weekly decide, monthly only vetoes when strongly opposite."""

from __future__ import annotations

import datetime as dt
import unittest

from app.candle_types import Candle
from app.htf_trend_filter import IST, htf_trend_bias

TODAY = dt.date(2026, 12, 4)   # Friday: week Nov 30 - Dec 4 and December are in progress


def _bars(nov20: float, nov27: float, nov30: float, dec2: float, dec3: float):
    """Oct closes at 100; then the given closes (other sessions carry the last value)."""
    fixed = {dt.date(2026, 11, 20): nov20, dt.date(2026, 11, 27): nov27,
             dt.date(2026, 11, 30): nov30, dt.date(2026, 12, 2): dec2, dt.date(2026, 12, 3): dec3}
    out, price, d = [], 100.0, dt.date(2026, 10, 1)
    while d <= dt.date(2026, 12, 3):
        if d.weekday() < 5:
            price = fixed.get(d, price)
            ts = int(dt.datetime(d.year, d.month, d.day, 15, 30, tzinfo=IST).timestamp() * 1000)
            out.append(Candle(ts_ms=ts, o=price, h=price, l=price, c=price, v=1.0))
        d += dt.timedelta(days=1)
    return out


def _bias(bars, mode="dw_veto", veto=3.0):
    return htf_trend_bias(bars, today=TODAY, mode=mode, monthly_veto_pct=veto)


class DwVetoTest(unittest.TestCase):
    def test_put_with_mildly_up_month_allowed(self):
        bars = _bars(nov20=130, nov27=125, nov30=101, dec2=100.5, dec3=100)   # month +1%
        res = _bias(bars)
        self.assertEqual((res.daily, res.weekly, res.monthly), ("bearish", "bearish", "bullish"))
        self.assertEqual(res.bias, "PUT")
        self.assertEqual(_bias(bars, mode="strict").bias, "NEUTRAL")         # old rule blocked it

    def test_put_against_strongly_up_month_vetoed(self):
        res = _bias(_bars(nov20=130, nov27=125, nov30=120, dec2=119, dec3=118))   # month +20%
        self.assertEqual(res.bias, "NEUTRAL")

    def test_call_with_mildly_down_month_allowed(self):
        res = _bias(_bars(nov20=90, nov27=95, nov30=99, dec2=99.5, dec3=100))    # month -1%
        self.assertEqual((res.daily, res.weekly, res.monthly), ("bullish", "bullish", "bearish"))
        self.assertEqual(res.bias, "CALL")

    def test_call_against_strongly_down_month_vetoed(self):
        res = _bias(_bars(nov20=80, nov27=85, nov30=90, dec2=90.5, dec3=91))     # month -10%
        self.assertEqual(res.bias, "NEUTRAL")

    def test_veto_threshold_is_configurable(self):
        bars = _bars(nov20=130, nov27=125, nov30=120, dec2=119, dec3=118)
        self.assertEqual(_bias(bars, veto=25.0).bias, "PUT")

    def test_daily_and_weekly_disagree_is_neutral(self):
        res = _bias(_bars(nov20=90, nov27=95, nov30=99, dec2=100, dec3=99.5))    # weekly up, daily down
        self.assertEqual(res.bias, "NEUTRAL")

    def test_all_three_agree_still_trades(self):
        res = _bias(_bars(nov20=90, nov27=95, nov30=110, dec2=110.5, dec3=111))
        self.assertEqual(res.bias, "CALL")
        self.assertEqual(_bias(_bars(nov20=90, nov27=95, nov30=110, dec2=110.5, dec3=111), mode="strict").bias, "CALL")


if __name__ == "__main__":
    unittest.main()
