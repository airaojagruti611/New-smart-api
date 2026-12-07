import datetime as dt
import unittest

import pandas as pd

from lab import live_code  # noqa: F401
from lab import fyers
from lab.live_code import IST
from download_fyers import build_cmd


def _ts(h, m, day=dt.date(2026, 10, 5)):
    return int(dt.datetime(day.year, day.month, day.day, h, m, tzinfo=IST).timestamp())


def _eq(rows):
    return pd.DataFrame([{"ts": t, "time_ist": None, "open": o, "high": h, "low": l, "close": c,
                          "volume": v, "symbol": "X"} for t, o, h, l, c, v in rows])


def _opt(rows):
    return pd.DataFrame([{"ts": t, "time_ist": None, "open": c, "high": c, "low": c, "close": c, "volume": v,
                          "open_interest": 100.0, "implied_volatility": iv, "delta": d, "gamma": 0.01,
                          "theta": -0.1, "vega": 0.1, "symbol": f"NSE:X26OCT{int(k)}{cp}", "underlying": "X",
                          "strike": k, "cp": cp, "expiry": "2026-10-27"} for t, k, cp, c, v, iv, d in rows])


class EqTest(unittest.TestCase):
    def test_bar_end_session_and_bad_rows(self):
        raw = _eq([(_ts(9, 14), 1, 1, 1, 1, 1), (_ts(9, 15), 10, 11, 9, 10.5, 5), (_ts(9, 15), 10, 11, 9, 10.6, 6),
                   (_ts(15, 29), 10, 11, 9, 10, 1), (_ts(15, 30), 10, 11, 9, 10, 1), (_ts(10, 0), 10, 9, 11, 10, 1)])
        out, st = fyers.curate_eq_1m(raw)
        self.assertEqual(list(out["ts_ms"]), [_ts(9, 15) * 1000 + 59_999, _ts(15, 29) * 1000 + 59_999])
        self.assertEqual(out["c"].iloc[0], 10.6)                       # duplicate: last wins
        self.assertEqual((st["outside_session"], st["bad_ohlc"], st["duplicates"]), (2, 1, 1))

    def test_daily_canonical_close(self):
        raw = _eq([(int(dt.datetime(2026, 10, 5, tzinfo=dt.timezone.utc).timestamp()), 1, 2, 0.5, 1.5, 9)])
        out, _ = fyers.curate_eq_1d(raw)
        t = dt.datetime.fromtimestamp(out["ts_ms"].iloc[0] / 1000, IST)
        self.assertEqual((t.date(), t.hour, t.minute, t.second), (dt.date(2026, 10, 5), 15, 29, 59))

    def test_merge_keeps_existing(self):
        a = pd.DataFrame({"ts_ms": [1, 2], "o": [1, 1], "h": [1, 1], "l": [1, 1], "c": [1, 1], "v": [1, 1]})
        b = pd.DataFrame({"ts_ms": [2, 3], "o": [9, 9], "h": [9, 9], "l": [9, 9], "c": [9, 9], "v": [9, 9]})
        m = fyers.merge_keep_existing(a, b)
        self.assertEqual(list(m["c"]), [1, 1, 9])


class OptTest(unittest.TestCase):
    def test_traded_flag_iv_and_session(self):
        raw = _opt([(_ts(9, 15), 100, "CE", 5.0, 10, 30.0, 0.5), (_ts(9, 16), 100, "CE", 5.0, 0, 30.0, 0.5),
                    (_ts(15, 35), 100, "CE", 5.0, 3, 30.0, 0.5), (_ts(9, 15), 100, "PE", 4.0, 2, 0.0, -0.5),
                    (_ts(9, 15), 100, "XX", 4.0, 2, 20.0, -0.5)])
        out, st = fyers.curate_opt_1m(raw)
        self.assertEqual(len(out), 3)
        self.assertEqual(st["outside_session"], 1)
        self.assertEqual(st["bad_contract"], 1)
        self.assertEqual(st["filled_bars"], 1)
        self.assertEqual(out.loc[out["cp"] == "PE", "iv"].isna().all(), True)   # IV 0 -> missing
        self.assertEqual(out["contract"].iloc[0], "X26OCT100CE")

    def test_stub(self):
        self.assertTrue(fyers.is_stub(_opt([(_ts(9, 15), 100, "CE", 5.0, 1, 30.0, 0.5)])))
        rows = [(_ts(9, 15, dt.date(2026, 10, d)), k, cp, 5.0, 1, 30.0, 0.5)
                for d in (5, 6) for k in (100, 110) for cp in ("CE", "PE")]
        self.assertFalse(fyers.is_stub(_opt(rows)))

    def test_atm_coverage(self):
        day = dt.date(2026, 10, 5)
        rows = [(_ts(9, 15, day), k, cp, 5.0, 1, 30.0, 0.5 if cp == "CE" else -0.5)
                for k in range(70, 140, 10) for cp in ("CE", "PE")]
        opt, _ = fyers.curate_opt_1m(_opt(rows))
        spot = pd.DataFrame({"ts_ms": [_ts(9, 15, day) * 1000 + 59_999], "c": [101.0]})
        self.assertEqual(fyers.atm_coverage(opt, spot, width=3), 100.0)        # ATM 100, 70..130 present
        self.assertEqual(fyers.atm_coverage(opt[opt["strike"] != 130], spot, width=3), 0.0)
        self.assertIsNone(fyers.atm_coverage(opt, None))
        q = fyers.opt_quality(opt, spot)
        self.assertEqual((q["contracts"], q["bad_delta"], q["traded_pct"], q["greeks_missing_pct"]), (14, 0, 100.0, 0.0))
        opt.loc[0, "delta"] = float("nan")
        opt.loc[1, "delta"] = 0.4                                             # PE with positive delta
        q = fyers.opt_quality(opt, spot)
        self.assertEqual(q["bad_delta"], 1)
        self.assertGreater(q["greeks_missing_pct"], 0)


class DownloadCmdTest(unittest.TestCase):
    def test_filters(self):
        cmd = build_cmd("rclone", "gdrive", ["eq_1d", "opt_1m"], ["HDFCBANK"], "8M", True)
        self.assertIn("/eq_1d/HDFCBANK.parquet", cmd)
        self.assertIn("/opt_1m/*/HDFCBANK.parquet", cmd)
        self.assertIn("--dry-run", cmd)
        self.assertIn(fyers_folder := "1Q6tbpxilFFTvX07ZnifZpGNhzQUDuS2E", cmd)
        all_cmd = build_cmd("rclone", "gdrive", ["eq_1m"], [], "8M", False)
        self.assertIn("/eq_1m/**", all_cmd)


if __name__ == "__main__":
    unittest.main()
