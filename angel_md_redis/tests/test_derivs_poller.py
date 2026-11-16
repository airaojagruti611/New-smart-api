"""Futures OI build-up + India VIX REST poller: pure logic and the runner on a fake REST + in-memory Redis."""

from __future__ import annotations

import datetime as dt
import json
import unittest

import run_derivs_poller as R
from app import derivs as D

TODAY = dt.date(2026, 11, 17)
NOW = 1_800_000_000_000
FEED = "17-Nov-2026 11:00:00"
CFG = D.DerivsConfig(oi_chg_pct_min=0.5, price_chg_pct_min=0.05, window_sec=300, roll_days=3, months=2)


class FakeRedis:
    def __init__(self):
        self.kv, self.ttl, self.streams = {}, {}, {}

    def xadd(self, k, fields, maxlen=None, approximate=True):
        self.streams.setdefault(k, []).append(dict(fields))

    def get(self, k):
        return self.kv.get(k)

    def set(self, k, v, ex=None, **kw):
        self.kv[k] = v
        self.ttl[k] = ex
        return True


def sm_row(name, tsym, token, expiry, it="FUTSTK", exch="NFO"):
    return {"name": name, "symbol": tsym, "token": token, "expiry": expiry, "instrumenttype": it,
            "exch_seg": exch, "strike": "-1.000000"}


ROWS = [
    sm_row("RELIANCE", "RELIANCE27OCT26FUT", "1", "27OCT2026"),          # expired
    sm_row("RELIANCE", "RELIANCE19NOV26FUT", "2", "19NOV2026"),          # 2 days out -> rolled past
    sm_row("RELIANCE", "RELIANCE24DEC26FUT", "3", "24DEC2026"),
    sm_row("RELIANCE", "RELIANCE28JAN27FUT", "4", "28JAN2027"),
    sm_row("RELIANCE", "RELIANCE26NOVFUT", "9", "26NOV2026", exch="BFO"),
    sm_row("LTF", "LTF24DEC26FUT", "5", "24DEC2026"),
    sm_row("LT", "LT24DEC26FUT", "6", "24DEC2026"),
    sm_row("LT", "LT24DEC2626000CE", "7", "24DEC2026", it="OPTSTK"),
    sm_row("NIFTY", "NIFTY24NOV26FUT", "8", "24NOV2026", it="FUTIDX"),
]


def quote(ex, tok, ltp, oi=None, close=None, feed=FEED, open_=None):
    return {"exchange": ex, "symbolToken": tok, "tradingSymbol": f"T{tok}", "ltp": ltp, "close": close,
            "open": open_, "opnInterest": oi, "exchFeedTime": feed, "tradeVolume": 1000}


def body(rows, unfetched=()):
    return {"status": True, "message": "SUCCESS", "errorcode": "",
            "data": {"fetched": list(rows), "unfetched": list(unfetched)}}


class TestResolve(unittest.TestCase):
    def test_roll_months_exact_name(self):
        f = D.resolve_futures(ROWS, ["RELIANCE", "LT", "NIFTY", "TCS"], TODAY, roll_days=3, months=2)
        self.assertEqual([c.token for c in f["RELIANCE"].contracts], ["3", "4"])
        self.assertEqual(f["RELIANCE"].primary.expiry, dt.date(2026, 12, 24))
        self.assertEqual([c.token for c in f["LT"].contracts], ["6"])           # not LTF, not the option
        self.assertEqual(f["NIFTY"].primary.token, "8")                          # FUTIDX ok
        self.assertNotIn("TCS", f)

    def test_no_roll_when_far(self):
        f = D.resolve_futures(ROWS, ["RELIANCE"], TODAY, roll_days=0, months=1)
        self.assertEqual([c.token for c in f["RELIANCE"].contracts], ["2"])

    def test_fallback_to_nearest_when_none_far_enough(self):
        f = D.resolve_futures(ROWS, ["NIFTY"], TODAY, roll_days=30, months=2)
        self.assertEqual(f["NIFTY"].primary.token, "8")


class TestBatching(unittest.TestCase):
    def test_chunks_of_50_dedup_mixed_exchanges(self):
        pairs = [("NFO", str(i)) for i in range(120)] + [("NFO", "0"), ("NSE", D.VIX_TOKEN)]
        b = D.batch_exchange_tokens(pairs, 50)
        self.assertEqual([sum(len(v) for v in x.values()) for x in b], [50, 50, 21])
        self.assertEqual(b[-1]["NSE"], [D.VIX_TOKEN])
        self.assertEqual(b[0]["NFO"][:2], ["0", "1"])

    def test_empty(self):
        self.assertEqual(D.batch_exchange_tokens([]), [])


class TestClassify(unittest.TestCase):
    def test_quadrants(self):
        c = lambda p, o: D.classify(p, o, 0.05, 0.5)
        self.assertEqual(c(0.3, 1.0), D.LONG_BUILDUP)
        self.assertEqual(c(-0.3, 1.0), D.SHORT_BUILDUP)
        self.assertEqual(c(0.3, -1.0), D.SHORT_COVERING)
        self.assertEqual(c(-0.3, -1.0), D.LONG_UNWINDING)

    def test_thresholds_and_unknown(self):
        c = lambda p, o: D.classify(p, o, 0.05, 0.5)
        self.assertEqual(c(0.01, 5.0), D.NEUTRAL)
        self.assertEqual(c(1.0, 0.2), D.NEUTRAL)
        self.assertEqual(c(None, 2.0), D.NEUTRAL)
        self.assertEqual(c(0.05, 0.5), D.LONG_BUILDUP)       # boundary inclusive

    def test_pct(self):
        self.assertAlmostEqual(D.pct(101, 100), 1.0)
        self.assertIsNone(D.pct(1, 0))
        self.assertIsNone(D.pct(None, 1))


class TestPayloads(unittest.TestCase):
    def setUp(self):
        self.fs = D.resolve_futures(ROWS, ["RELIANCE"], TODAY, 3, 2)["RELIANCE"]

    def obs(self, ltp, oi3, oi4, close=1000.0):
        q = D.parse_quotes(body([quote("NFO", "3", ltp, oi3, close, open_=1000.0), quote("NFO", "4", ltp + 5, oi4)]))
        return D.futures_observation(self.fs, q)

    def test_observation_sums_months(self):
        o = self.obs(1010.0, 1000, 500)
        self.assertEqual(o["oi"], 1500)
        self.assertEqual(o["oi_primary"], 1000)
        self.assertEqual(o["prev_close"], 1000.0)
        self.assertEqual(len(o["legs"]), 2)

    def test_observation_none_without_primary_ltp_or_any_oi(self):
        q = D.parse_quotes(body([quote("NFO", "4", 1000, 10)]))
        self.assertIsNone(D.futures_observation(self.fs, q))
        q = D.parse_quotes(body([quote("NFO", "3", 1000, None), quote("NFO", "4", 1000, None)]))
        self.assertIsNone(D.futures_observation(self.fs, q))

    def test_window_classification_and_consumer_fields(self):
        st = D.SymState()
        day = TODAY.isoformat()
        p0 = D.update_and_build("RELIANCE", self.fs, self.obs(1000.0, 1000, 500), st, NOW, day, CFG)
        self.assertEqual(p0["buildup_type"], D.NEUTRAL)                  # nothing to compare yet
        p1 = D.update_and_build("RELIANCE", self.fs, self.obs(1001.0, 1004, 500), st, NOW + 60_000, day, CFG)
        self.assertEqual(p1["interval_buildup_type"], D.NEUTRAL)          # +0.27% OI < 0.5%
        p = None
        for i, (px, oi) in enumerate([(1003, 1010), (1005, 1020), (1008, 1030), (1010, 1040)], start=2):
            p = D.update_and_build("RELIANCE", self.fs, self.obs(float(px), oi, 500), st, NOW + i * 60_000, day, CFG)
        # Exit engine contract: buildup_type + ts_ms
        self.assertEqual(p["buildup_type"], D.LONG_BUILDUP)
        self.assertEqual(p["ts_ms"], NOW + 300_000)
        self.assertEqual(p["window_span_sec"], 300.0)
        self.assertAlmostEqual(p["oi_change_pct"], D.pct(1540, 1500))
        self.assertEqual(p["oi_day_open"], 1500)
        self.assertEqual(p["oi_change_day"], 40)
        self.assertEqual(p["day_buildup_type"], D.LONG_BUILDUP)          # +1% vs close, +2.7% OI
        self.assertEqual(p["oi_prev"], 1530)
        self.assertEqual(p["tradingsymbol"], "RELIANCE24DEC26FUT")
        self.assertEqual(p["expiry"], "2026-12-24")
        self.assertEqual(p["contract_key"], "3,4")
        json.dumps(p)

    def test_short_buildup_and_unwinding(self):
        for px, oi, want in ((990.0, 1600, D.SHORT_BUILDUP), (990.0, 1400, D.LONG_UNWINDING),
                             (1010.0, 1400, D.SHORT_COVERING)):
            st = D.SymState()
            D.update_and_build("RELIANCE", self.fs, self.obs(1000.0, 1000, 500), st, NOW, "d", CFG)
            p = D.update_and_build("RELIANCE", self.fs, self.obs(px, oi - 500, 500), st, NOW + 300_000, "d", CFG)
            self.assertEqual(p["buildup_type"], want)

    def test_new_day_and_roll_reset_baselines(self):
        st = D.SymState()
        D.update_and_build("RELIANCE", self.fs, self.obs(1000.0, 1000, 500), st, NOW, "d1", CFG)
        p = D.update_and_build("RELIANCE", self.fs, self.obs(1000.0, 2000, 500), st, NOW + 60_000, "d2", CFG)
        self.assertEqual(p["oi_day_open"], 2500)
        self.assertIsNone(p["oi_prev"])
        rolled = D.FutSet("RELIANCE", self.fs.contracts[1:])
        q = D.parse_quotes(body([quote("NFO", "4", 1001.0, 900, 1000.0)]))
        p = D.update_and_build("RELIANCE", rolled, D.futures_observation(rolled, q), st, NOW + 120_000, "d2", CFG)
        self.assertEqual(p["oi_day_open"], 900)
        self.assertEqual(p["buildup_type"], D.NEUTRAL)

    def test_restore_state(self):
        st = D.restore_state({"day": "d", "contract_key": "3,4", "oi_day_open": 10, "price_day_open": 5}, "d")
        self.assertEqual((st.key, st.oi_day_open, st.price_day_open), ("3,4", 10.0, 5.0))
        self.assertIsNone(D.restore_state({"day": "old", "oi_day_open": 10}, "d").oi_day_open)
        self.assertIsNone(D.restore_state(None, "d").oi_day_open)

    def test_vix_payload_matches_consumers(self):
        v = D.vix_payload(quote("NSE", D.VIX_TOKEN, 13.25, close=12.5), NOW)
        self.assertEqual((v["value"], v["ltp"], v["vix"], v["ts_ms"]), (13.25, 13.25, 13.25, NOW))
        self.assertAlmostEqual(v["change_pct"], 6.0)
        self.assertIsNone(D.vix_payload({"ltp": 0}, NOW))
        self.assertIsNone(D.vix_payload(None, NOW))

    def test_stale_feed(self):
        self.assertFalse(D.is_stale_feed(FEED, TODAY))
        self.assertTrue(D.is_stale_feed("14-Nov-2026 15:29:59", TODAY))
        self.assertFalse(D.is_stale_feed("", TODAY))            # unknown -> not blocked


class FakeRest:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, mode, exchange_tokens):
        self.calls.append((mode, json.loads(json.dumps(exchange_tokens))))
        r = self.responses.pop(0) if self.responses else body([])
        if isinstance(r, Exception):
            raise r
        return r


def mk(rest, symbols=("RELIANCE", "LT"), **kw):
    r = FakeRedis()
    sleeps = []
    p = R.DerivsPoller(r, rest, list(symbols), lambda today: D.resolve_futures(ROWS, symbols, today, 3, 2),
                       CFG, sleep=sleeps.append, enable_fut=True, enable_vix=True, req_sleep=1.1, **kw)
    return p, r, sleeps


GOOD = body([quote("NFO", "3", 1000.0, 1000, 990.0), quote("NFO", "4", 1005.0, 500),
             quote("NFO", "6", 3500.0, 2000, 3490.0), quote("NSE", D.VIX_TOKEN, 14.0, close=13.0)])


class TestRunner(unittest.TestCase):
    def test_one_request_writes_futures_and_vix(self):
        rest = FakeRest([GOOD])
        p, r, sleeps = mk(rest)
        st = p.poll_once(NOW, TODAY)
        self.assertEqual(len(rest.calls), 1)
        mode, toks = rest.calls[0]
        self.assertEqual(mode, "FULL")
        self.assertEqual(sorted(toks["NFO"]), ["3", "4", "6"])
        self.assertEqual(toks["NSE"], [D.VIX_TOKEN])
        self.assertEqual((st["fut_written"], st["vix_written"], st["failed"]), (2, 1, 0))
        fut = json.loads(r.get(R.FUT_PREFIX + "RELIANCE"))
        self.assertIn(fut["buildup_type"], {D.NEUTRAL})
        self.assertEqual(fut["ts_ms"], NOW)
        self.assertEqual(fut["oi"], 1500)
        vix = json.loads(r.get(R.VIX_KEY))
        self.assertEqual((vix["value"], vix["ltp"], vix["ts_ms"]), (14.0, 14.0, NOW))
        self.assertEqual(r.ttl[R.VIX_KEY], R.KEY_TTL_SEC)
        self.assertEqual(sleeps, [])
        cyc = r.streams[R.STATUS_STREAM][-1]
        self.assertEqual((cyc["requests"], cyc["fut_written"], cyc["ts_ms"]), ("1", "2", str(NOW)))

    def test_batches_respect_limit_and_pause(self):
        rest = FakeRest([GOOD, body([])])
        p, r, sleeps = mk(rest, max_tokens=2)
        st = p.poll_once(NOW, TODAY)
        self.assertEqual(st["requests"], 2)
        self.assertEqual([sum(len(v) for v in c[1].values()) for c in rest.calls], [2, 2])
        self.assertEqual(sleeps, [1.1])

    def test_rate_limit_single_retry(self):
        rl = {"status": False, "message": "Access denied because of exceeding access rate", "http_status": 403}
        rest = FakeRest([rl, GOOD])
        p, r, sleeps = mk(rest)
        st = p.poll_once(NOW, TODAY)
        self.assertEqual(len(rest.calls), 2)
        self.assertEqual(sleeps, [R.RATE_LIMIT_BACKOFF_SEC])
        self.assertEqual(st["fut_written"], 2)

    def test_failure_keeps_last_value(self):
        rest = FakeRest([GOOD, {"status": False, "message": "Invalid API Key", "errorcode": "AG8004"},
                         RuntimeError("network")])
        p, r, _ = mk(rest)
        p.poll_once(NOW, TODAY)
        before = dict(r.kv)
        st = p.poll_once(NOW + 60_000, TODAY)
        self.assertEqual((st["failed"], st["fut_written"], st["vix_written"]), (1, 0, 0))
        st = p.poll_once(NOW + 120_000, TODAY)
        self.assertEqual(st["failed"], 1)
        for k in (R.VIX_KEY, R.FUT_PREFIX + "RELIANCE", R.FUT_PREFIX + "LT"):
            self.assertEqual(r.kv[k], before[k])

    def test_auth_error_raises_for_relogin(self):
        rest = FakeRest([{"status": False, "message": "Invalid Token", "errorcode": "AG8001"}])
        p, r, _ = mk(rest)
        with self.assertRaises(R.AuthError):
            p.poll_once(NOW, TODAY)

    def test_stale_feed_not_written(self):
        old = "14-Nov-2026 15:29:59"
        rest = FakeRest([body([quote("NFO", "3", 1000.0, 1000, feed=old), quote("NFO", "4", 1000.0, 500, feed=old),
                               quote("NSE", D.VIX_TOKEN, 14.0, feed=old)])])
        p, r, _ = mk(rest, symbols=("RELIANCE",))
        st = p.poll_once(NOW, TODAY)
        self.assertEqual((st["fut_written"], st["fut_skipped"], st["vix_written"]), (0, 1, 0))
        self.assertIsNone(r.get(R.VIX_KEY))

    def test_resolver_failure_keeps_vix(self):
        rest = FakeRest([GOOD])
        r = FakeRedis()

        def boom(today):
            raise OSError("scripmaster download failed")
        p = R.DerivsPoller(r, rest, ["RELIANCE"], boom, CFG, sleep=lambda s: None, enable_fut=True, enable_vix=True)
        st = p.poll_once(NOW, TODAY)
        self.assertEqual((st["tokens"], st["vix_written"]), (1, 1))
        self.assertIsNone(p.resolved_day)                     # retried next cycle

    def test_restart_restores_day_baseline(self):
        rest = FakeRest([GOOD])
        p, r, _ = mk(rest)
        p.poll_once(NOW, TODAY)
        moved = body([quote("NFO", "3", 1010.0, 1100, 990.0), quote("NFO", "4", 1015.0, 500),
                      quote("NSE", D.VIX_TOKEN, 14.0)])
        p2 = R.DerivsPoller(r, FakeRest([moved]), ["RELIANCE"],
                            lambda t: D.resolve_futures(ROWS, ["RELIANCE"], t, 3, 2), CFG,
                            sleep=lambda s: None, enable_fut=True, enable_vix=True)
        p2.poll_once(NOW + 60_000, TODAY)
        fut = json.loads(r.get(R.FUT_PREFIX + "RELIANCE"))
        self.assertEqual(fut["oi_day_open"], 1500)
        self.assertEqual(fut["oi_change_day"], 100)

    def test_exit_engine_reads_payload(self):
        """Mirror run_exit_engine: fresh(doc) on ts_ms then buildup_type."""
        from app.freshness import is_fresh_ts
        rest = FakeRest([GOOD])
        p, r, _ = mk(rest)
        p.poll_once(NOW, TODAY)
        fut = json.loads(r.get(R.FUT_PREFIX + "RELIANCE"))
        self.assertTrue(is_fresh_ts(int(fut["ts_ms"]), NOW + 60_000, 180_000))
        self.assertIn(fut.get("buildup_type"), {D.LONG_BUILDUP, D.SHORT_BUILDUP, D.SHORT_COVERING,
                                                D.LONG_UNWINDING, D.NEUTRAL})

    def test_market_hours(self):
        ist = R.IST
        self.assertTrue(R.in_market_hours(dt.datetime(2026, 11, 17, 10, 0, tzinfo=ist)))
        self.assertFalse(R.in_market_hours(dt.datetime(2026, 11, 17, 15, 30, tzinfo=ist)))
        self.assertFalse(R.in_market_hours(dt.datetime(2026, 11, 21, 10, 0, tzinfo=ist)))   # Saturday


if __name__ == "__main__":
    unittest.main()
