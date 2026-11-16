"""
app/volume_weakening.py
───────────────────────
"Volume Weakening" exit condition (Greeks Analyzer, Final Trading Logic):

    Exit Condition:  Greeks Phase = Distribution  OR  Volume Weakening -> EXIT

The spec gives no formula. Built from the Volume Analyzer's own inputs
(closed 1m bars: volume, buyer %, SMA-20 volume surge), over the last
WINDOW bars:

  participation_fading = volume falling bar over bar for WINDOW bars
                          OR mean volume surge (volume / SMA20) < FADE_SURGE
  long side  (CE holder, bullish move):
     buyers_fading = buyer % dropped >= SHARE_DROP_PTS over the window
                     OR latest buyer % < 50 (sellers now dominate)
     price_stall   = latest close <= highest close of the earlier window bars
     weakening     = participation_fading AND (buyers_fading OR price_stall)
  short side (PE holder) mirrors with seller % and lowest close.

A side needs at least WINDOW bars; fewer -> None (unknown, never False).

No I/O here — run_volume_analyzer.py publishes md:exit:volume_weakening.
"""

from __future__ import annotations

import os
from dataclasses import asdict, dataclass
from typing import List, Optional, Sequence


def _envf(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except Exception:
        return float(default)


WINDOW = int(_envf("VOLUME_WEAK_WINDOW", 3))
FADE_SURGE = _envf("VOLUME_WEAK_FADE_SURGE", 0.8)
SHARE_DROP_PTS = _envf("VOLUME_WEAK_SHARE_DROP_PTS", 10.0)


@dataclass(frozen=True)
class VolumeBar:
    ts_ms: int
    close: float
    volume: float
    buy_pct: float
    sell_pct: float
    surge: Optional[float] = None    # volume / SMA20, None during warmup


@dataclass(frozen=True)
class WeakeningResult:
    ts_ms: int
    exit_ce: Optional[bool]          # bullish position (long CE) should exit
    exit_pe: Optional[bool]          # bearish position (long PE) should exit
    participation_fading: Optional[bool]
    reasons_ce: List[str]
    reasons_pe: List[str]
    mean_surge: Optional[float]

    def to_dict(self) -> dict:
        return asdict(self)


def assess(bars: Sequence[VolumeBar], window: int = WINDOW, fade_surge: float = FADE_SURGE,
           share_drop_pts: float = SHARE_DROP_PTS) -> WeakeningResult:
    if window < 2 or len(bars) < window:
        ts = bars[-1].ts_ms if bars else 0
        return WeakeningResult(ts, None, None, None, ["insufficient_bars"], ["insufficient_bars"], None)
    w = list(bars)[-window:]
    last = w[-1]

    vols = [b.volume for b in w]
    falling = all(vols[i] < vols[i - 1] for i in range(1, len(vols)))
    surges = [b.surge for b in w if b.surge is not None]
    mean_surge = round(sum(surges) / len(surges), 4) if surges else None
    below_avg = mean_surge is not None and mean_surge < fade_surge
    fading = falling or below_avg
    common: List[str] = []
    if falling:
        common.append("volume_falling")
    if below_avg:
        common.append(f"volume_below_avg({mean_surge})")

    earlier = w[:-1]
    rce: List[str] = list(common)
    buy_drop = w[0].buy_pct - last.buy_pct
    buyers_fading = buy_drop >= share_drop_pts or last.buy_pct < 50.0
    price_stall_up = last.close <= max(b.close for b in earlier)
    if buy_drop >= share_drop_pts:
        rce.append(f"buy_share_drop({buy_drop:.1f})")
    if last.buy_pct < 50.0:
        rce.append("sellers_dominate")
    if price_stall_up:
        rce.append("price_stall")
    exit_ce = fading and (buyers_fading or price_stall_up)

    rpe: List[str] = list(common)
    sell_drop = w[0].sell_pct - last.sell_pct
    sellers_fading = sell_drop >= share_drop_pts or last.sell_pct < 50.0
    price_stall_dn = last.close >= min(b.close for b in earlier)
    if sell_drop >= share_drop_pts:
        rpe.append(f"sell_share_drop({sell_drop:.1f})")
    if last.sell_pct < 50.0:
        rpe.append("buyers_dominate")
    if price_stall_dn:
        rpe.append("price_stall")
    exit_pe = fading and (sellers_fading or price_stall_dn)

    return WeakeningResult(
        ts_ms=last.ts_ms, exit_ce=exit_ce, exit_pe=exit_pe, participation_fading=fading,
        reasons_ce=rce if exit_ce else [], reasons_pe=rpe if exit_pe else [], mean_surge=mean_surge,
    )
