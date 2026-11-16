"""Volume Weakening exit signal (spec: Distribution OR Volume Weakening -> EXIT)."""

from __future__ import annotations

import unittest

from app.volume_weakening import VolumeBar, assess


def b(i, close, vol, buy, surge=None):
    return VolumeBar(ts_ms=i, close=close, volume=vol, buy_pct=buy, sell_pct=100.0 - buy, surge=surge)


class WeakeningTest(unittest.TestCase):
    def test_long_exit_on_fading_volume_and_buyers(self):
        r = assess([b(1, 100.0, 9000, 72), b(2, 100.5, 7000, 64), b(3, 100.4, 5000, 55)])
        self.assertTrue(r.exit_ce)
        self.assertIn("volume_falling", r.reasons_ce)
        self.assertIn("price_stall", r.reasons_ce)

    def test_healthy_trend_no_exit(self):
        # rising volume + rising price + buyers holding
        r = assess([b(1, 100.0, 5000, 65, 1.2), b(2, 100.6, 7000, 68, 1.5), b(3, 101.2, 9000, 70, 1.9)])
        self.assertFalse(r.exit_ce)
        self.assertFalse(r.participation_fading)

    def test_short_side_mirror(self):
        # falling price, falling volume, sellers fading
        r = assess([b(1, 100.0, 9000, 30), b(2, 99.4, 7000, 38), b(3, 99.5, 5000, 45)])
        self.assertTrue(r.exit_pe)

    def test_below_average_surge_counts_as_fading(self):
        r = assess([b(1, 100.0, 5000, 60, 0.7), b(2, 100.0, 5200, 58, 0.7), b(3, 99.9, 5100, 52, 0.6)])
        self.assertTrue(r.participation_fading)
        self.assertTrue(r.exit_ce)

    def test_insufficient_bars_unknown(self):
        r = assess([b(1, 100.0, 1, 50)])
        self.assertIsNone(r.exit_ce)
        self.assertIsNone(r.exit_pe)


class PublishTest(unittest.TestCase):
    def test_runner_publishes_stream_and_latest_key(self):
        import json
        from collections import deque

        import run_volume_analyzer as rva
        from app.candle_types import Candle
        from app.volume_analyzer import VolumeResult

        class FakeRedis:
            def __init__(self):
                self.streams, self.kv = {}, {}

            def xadd(self, name, fields, **kw):
                self.streams.setdefault(name, []).append(fields)

            def set(self, k, v, ex=None):
                self.kv[k] = v

        r = FakeRedis()
        bars = deque(maxlen=12)
        for i, (c, v, buy) in enumerate([(100.0, 9000, 72), (100.5, 7000, 64), (100.4, 5000, 55)]):
            res = VolumeResult(high=c, low=c, close=c, volume=v, buy_pct=buy, sell_pct=100 - buy,
                               volume_surge=None, signal="Bullish Volume")
            rva.publish_weakening(r, "ABC", bars, Candle(ts_ms=i, o=c, h=c, l=c, c=c, v=v), res)
        self.assertEqual(len(r.streams["md:exit:volume_weakening"]), 1)
        doc = json.loads(r.kv["md:exit:volume_weakening:latest:ABC"])
        self.assertEqual(doc["exit_ce"], "1")
        self.assertEqual(doc["symbol"], "ABC")


if __name__ == "__main__":
    unittest.main()
