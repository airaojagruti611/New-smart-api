"""
app/vacuum_zone.py
───────────────────────
Liquidity Vacuum Zones — the input for Module 8's "Step 4 — Liquidity
Adjustment: if vacuum_zone: multiplier += 0.4".

A vacuum is a price band with little traded volume and little open
interest: price tends to move through it quickly because nobody defends it.

  1. Volume profile (session 1m candles): each bar's volume is spread
     evenly over the price bins its high-low range touches. Bin width =
     BIN_PCT of spot. A bin is a low-volume node (LVN) when its volume is
     below LVN_RATIO x the median of the traded bins; untouched bins inside
     the traded range count as zero volume. Adjacent LVN bins merge into a
     zone; zones narrower than MIN_ZONE_PCT are dropped.
  2. Option-chain OI: a strike is an OI wall when its call+put OI is at
     least WALL_RATIO x the chain median, thin when below THIN_RATIO x
     median.
  3. Direction-aware verdict for spot:
        vacuum_above = an LVN zone starts within NEAR_PCT above spot (or
                       spot is inside it) AND no OI wall sits between spot
                       and the zone's far edge.
                       Without a volume profile: >= MIN_THIN_STRIKES
                       consecutive thin strikes above spot and no wall
                       within LOOKAHEAD_PCT.
        vacuum_below = mirror.

Expected Move uses vacuum_above for a bullish total score and
vacuum_below for a bearish one (run_expected_move.py). Unknown (no
candles and no OI) is None, never False.

No I/O here — Redis wiring lives in run_vacuum_zone.py.
"""

from __future__ import annotations

import math
import os
from dataclasses import asdict, dataclass
from statistics import median
from typing import Dict, List, Optional, Sequence, Tuple

from .candle_types import Candle


def _envf(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except Exception:
        return float(default)


BIN_PCT = _envf("VACUUM_BIN_PCT", 0.10)            # bin width, % of spot
LVN_RATIO = _envf("VACUUM_LVN_RATIO", 0.30)        # bin vol < 30% of median traded bin
MIN_ZONE_PCT = _envf("VACUUM_MIN_ZONE_PCT", 0.20)  # zone must span >= 0.2% of spot
NEAR_PCT = _envf("VACUUM_NEAR_PCT", 0.50)          # zone edge within 0.5% of spot (spec OI-wall distance)
LOOKAHEAD_PCT = _envf("VACUUM_LOOKAHEAD_PCT", 1.50)
WALL_RATIO = _envf("VACUUM_OI_WALL_RATIO", 2.0)
THIN_RATIO = _envf("VACUUM_OI_THIN_RATIO", 0.5)
MIN_THIN_STRIKES = int(_envf("VACUUM_MIN_THIN_STRIKES", 2))
MIN_BARS = int(_envf("VACUUM_MIN_BARS", 30))


@dataclass(frozen=True)
class Zone:
    lo: float
    hi: float
    volume_share: float      # zone volume / total profile volume
    source: str              # "volume"


@dataclass(frozen=True)
class VacuumResult:
    spot: float
    zones: List[Zone]
    oi_walls: List[float]
    oi_thin: List[float]
    vacuum_above: Optional[bool]
    vacuum_below: Optional[bool]
    above_zone: Optional[Zone]
    below_zone: Optional[Zone]
    n_bars: int
    reason: str

    def to_dict(self) -> dict:
        return asdict(self)


# ── Volume profile ─────────────────────────────────────────────────────

def volume_profile(candles: Sequence[Candle], bin_size: float) -> Tuple[float, List[float]]:
    """(floor price of bin 0, volume per bin). Bars with no range put all volume in one bin."""
    good = [c for c in candles if c.h >= c.l > 0 and c.v is not None and c.v >= 0]
    if not good or bin_size <= 0:
        return 0.0, []
    lo = min(c.l for c in good)
    hi = max(c.h for c in good)
    base = math.floor(lo / bin_size) * bin_size
    n = int(math.floor((hi - base) / bin_size)) + 1
    bins = [0.0] * n
    for c in good:
        i0 = min(n - 1, int(math.floor((c.l - base) / bin_size)))
        i1 = min(n - 1, int(math.floor((c.h - base) / bin_size)))
        share = c.v / (i1 - i0 + 1)
        for i in range(i0, i1 + 1):
            bins[i] += share
    return base, bins


def low_volume_zones(base: float, bins: Sequence[float], bin_size: float, spot: float,
                     lvn_ratio: float = LVN_RATIO, min_zone_pct: float = MIN_ZONE_PCT) -> List[Zone]:
    traded = [v for v in bins if v > 0]
    if not traded:
        return []
    med = median(traded)
    total = sum(bins) or 1.0
    thr = lvn_ratio * med
    zones: List[Zone] = []
    start = None
    acc = 0.0
    for i, v in enumerate(list(bins) + [math.inf]):   # sentinel closes the last run
        if v < thr:
            if start is None:
                start, acc = i, 0.0
            acc += v
            continue
        if start is not None:
            z_lo, z_hi = base + start * bin_size, base + i * bin_size
            if (z_hi - z_lo) / spot * 100.0 >= min_zone_pct - 1e-9:
                zones.append(Zone(lo=round(z_lo, 4), hi=round(z_hi, 4),
                                  volume_share=round(acc / total, 6), source="volume"))
            start = None
    return zones


# ── Option-chain OI ────────────────────────────────────────────────────

def classify_oi(strike_oi: Dict[float, float], wall_ratio: float = WALL_RATIO,
                thin_ratio: float = THIN_RATIO) -> Tuple[List[float], List[float]]:
    """(wall strikes, thin strikes) by call+put OI relative to the chain median."""
    vals = [v for v in strike_oi.values() if v is not None and v >= 0]
    if len(vals) < 3:
        return [], []
    med = median(vals)
    if med <= 0:
        return [], []
    walls = sorted(k for k, v in strike_oi.items() if v >= wall_ratio * med)
    thin = sorted(k for k, v in strike_oi.items() if v < thin_ratio * med)
    return walls, thin


def _thin_run(strikes: List[float], thin: set, spot: float, up: bool, lookahead: float) -> int:
    path = [k for k in strikes if (spot < k <= spot + lookahead) ] if up else \
           [k for k in sorted(strikes, reverse=True) if (spot - lookahead <= k < spot)]
    run = 0
    for k in path:
        if k in thin:
            run += 1
        else:
            break
    return run


# ── Verdict ────────────────────────────────────────────────────────────

def detect(
    spot: float,
    candles: Sequence[Candle],
    strike_oi: Optional[Dict[float, float]] = None,
    bin_pct: float = BIN_PCT,
    near_pct: float = NEAR_PCT,
    lookahead_pct: float = LOOKAHEAD_PCT,
    min_bars: int = MIN_BARS,
) -> VacuumResult:
    if spot is None or spot <= 0:
        return VacuumResult(0.0, [], [], [], None, None, None, None, 0, "invalid_spot")
    strike_oi = strike_oi or {}
    near = spot * near_pct / 100.0
    look = spot * lookahead_pct / 100.0
    reasons: List[str] = []

    zones: List[Zone] = []
    have_profile = len(candles) >= min_bars
    if have_profile:
        size = spot * bin_pct / 100.0
        base, bins = volume_profile(candles, size)
        zones = low_volume_zones(base, bins, size, spot)
    else:
        reasons.append(f"few_bars({len(candles)}<{min_bars})")

    walls, thin = classify_oi(strike_oi)
    have_oi = bool(walls or thin) or len(strike_oi) >= 3
    if not have_oi:
        reasons.append("no_oi_chain")

    def wall_between(a: float, b: float) -> bool:
        lo, hi = min(a, b), max(a, b)
        return any(lo < w <= hi or lo <= w < hi for w in walls)

    def side(up: bool) -> Tuple[Optional[bool], Optional[Zone]]:
        if have_profile:
            cands = []
            for z in zones:
                if up and z.hi > spot and z.lo - spot <= near:
                    cands.append((max(z.lo - spot, 0.0), z))
                if not up and z.lo < spot and spot - z.hi <= near:
                    cands.append((max(spot - z.hi, 0.0), z))
            if not cands:
                return False, None
            z = min(cands, key=lambda t: t[0])[1]
            far = z.hi if up else z.lo
            if have_oi and wall_between(spot, far):
                return False, z
            return True, z
        if have_oi:
            strikes = sorted(strike_oi)
            run = _thin_run(strikes, set(thin), spot, up, look)
            blocked = wall_between(spot, spot + look if up else spot - look)
            return (run >= MIN_THIN_STRIKES and not blocked), None
        return None, None

    above, az = side(True)
    below, bz = side(False)
    if not reasons:
        reasons.append("ok")
    return VacuumResult(
        spot=spot, zones=zones, oi_walls=walls, oi_thin=thin,
        vacuum_above=above, vacuum_below=below, above_zone=az, below_zone=bz,
        n_bars=len(candles), reason="|".join(reasons),
    )


def vacuum_for_direction(doc: Optional[dict], total_score: Optional[float]) -> Optional[bool]:
    """Pick the side of a published vacuum doc that matches the trade direction.
    Neutral score -> False (no directional move to accelerate); missing doc / side -> None."""
    if not doc:
        return None
    if total_score is None:
        return None
    if total_score == 0:
        return False
    raw = doc.get("vacuum_above") if total_score > 0 else doc.get("vacuum_below")
    if raw in (None, ""):
        return None
    if isinstance(raw, bool):
        return raw
    return str(raw).strip().lower() in ("1", "true", "yes")
