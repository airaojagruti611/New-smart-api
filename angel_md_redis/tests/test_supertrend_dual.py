"""
Supertrend (7,1) + (10,3): cross-check app.supertrend against an independent
port of TradingView's ta.supertrend (RMA ATR, Pine band/direction rules), and
check the MTF runner publishes both settings.
"""

from __future__ import annotations

import math
import random
import unittest

from app.candle_types import Candle
from app.supertrend import supertrend
from app.trend_filter import mtf_supertrend_bias


def _candles(n: int, seed: int, drift: float = 0.0) -> list[Candle]:
    rnd = random.Random(seed)
    out, c = [], 100.0
    for i in range(n):
        o = c
        c = max(1.0, o + drift + rnd.gauss(0, 0.6))
        h = max(o, c) + abs(rnd.gauss(0, 0.3))
        l = min(o, c) - abs(rnd.gauss(0, 0.3))
        out.append(Candle(ts_ms=(i + 1) * 60_000, o=o, h=h, l=l, c=c, v=1000.0))
    return out


def _pine_supertrend(candles: list[Candle], length: int, factor: float):
    """Port of Pine v5 ta.supertrend. Returns [(st, 'bullish'|'bearish'|None)]."""
    n = len(candles)
    tr = []
    for i, k in enumerate(candles):
        if i == 0:
            tr.append(k.h - k.l)
        else:
            pc = candles[i - 1].c
            tr.append(max(k.h - k.l, abs(k.h - pc), abs(k.l - pc)))
    atr = [math.nan] * n
    for i in range(n):
        if i == length - 1:
            atr[i] = sum(tr[:length]) / length
        elif i >= length:
            atr[i] = (atr[i - 1] * (length - 1) + tr[i]) / length

    up = [math.nan] * n
    lo = [math.nan] * n
    st = [math.nan] * n
    out = []
    for i, k in enumerate(candles):
        if math.isnan(atr[i]):
            out.append((None, None))
            continue
        src = (k.h + k.l) / 2
        u, d = src + factor * atr[i], src - factor * atr[i]
        pu = up[i - 1] if i and not math.isnan(up[i - 1]) else 0.0
        pl = lo[i - 1] if i and not math.isnan(lo[i - 1]) else 0.0
        pc = candles[i - 1].c if i else k.c
        lo[i] = d if (d > pl or pc < pl) else pl
        up[i] = u if (u < pu or pc > pu) else pu
        if i == 0 or math.isnan(atr[i - 1]):
            direction = 1  # Pine: 1 = down
        elif st[i - 1] == up[i - 1]:
            direction = -1 if k.c > up[i] else 1
        else:
            direction = 1 if k.c < lo[i] else -1
        st[i] = lo[i] if direction == -1 else up[i]
        out.append((st[i], "bullish" if direction == -1 else "bearish"))
    return out


class SupertrendMatchesTradingView(unittest.TestCase):
    def _check(self, length: int, factor: float) -> None:
        for seed in (1, 2, 3):
            cs = _candles(600, seed)
            ours = supertrend(cs, atr_period=length, multiplier=factor)
            ref = _pine_supertrend(cs, length, factor)
            # Seeds differ slightly (Pine includes bar-0 TR); ATR converges, so
            # compare after a warm-up of 200 bars.
            for i in range(200, len(cs)):
                p = ours[i]
                self.assertIsNotNone(p)
                self.assertEqual(p.direction, ref[i][1], f"seed={seed} bar={i}")
                self.assertAlmostEqual(p.supertrend, ref[i][0], places=4, msg=f"seed={seed} bar={i}")

    def test_7_1(self) -> None:
        self._check(7, 1.0)

    def test_10_3(self) -> None:
        self._check(10, 3.0)

    def test_10_3_flips_less_than_7_1(self) -> None:
        cs = _candles(1000, 7)

        def flips(pts):
            d = [p.direction for p in pts if p is not None]
            return sum(1 for a, b in zip(d, d[1:]) if a != b)

        f71 = flips(supertrend(cs, 7, 1.0))
        f103 = flips(supertrend(cs, 10, 3.0))
        self.assertLess(f103, f71)

    def test_10_3_needs_11_bars(self) -> None:
        cs = _candles(11, 1)
        self.assertIsNone(supertrend(cs[:10], 10, 3.0)[-1])
        self.assertIsNotNone(supertrend(cs, 10, 3.0)[-1])


class RunnerPublishesBoth(unittest.TestCase):
    def test_payload_fields(self) -> None:
        import run_supertrend_mtf_bias as rsb

        up = _candles(300, 11, drift=0.4)
        by_tf = {"30m": up, "10m": up, "5m": up, "1m": up}
        res, res2, payload = rsb.build_payload("NIFTY", by_tf, 123)

        tag = rsb.ST2_TAG
        self.assertEqual(tag, "10_3")
        # legacy fields untouched
        for k in ("bias", "bullish", "bearish", "st_30m", "st_10m", "st_5m", "st_1m"):
            self.assertIn(k, payload)
        for k in (f"bias_{tag}", f"bullish_{tag}", f"bearish_{tag}",
                  f"st_{tag}_30m", f"st_{tag}_10m", f"st_{tag}_5m", f"st_{tag}_1m"):
            self.assertIn(k, payload)
        self.assertEqual(payload["bias"], "CALL")
        self.assertEqual(payload[f"bias_{tag}"], "CALL")
        self.assertEqual(
            res2, mtf_supertrend_bias(by_tf, atr_period=10, multiplier=3.0, majority=rsb.ST_MAJORITY)
        )
        self.assertTrue(all(isinstance(v, str) for v in payload.values()))  # redis xadd-safe


if __name__ == "__main__":
    unittest.main()
