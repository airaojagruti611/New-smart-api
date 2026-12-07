"""
Shared contract between the Strike Intelligence Engine (strike_select.py),
the Dynamic Capital Engine (capital_alloc.py) and Adaptive Learning
(trade_outcome.py / strike_learning.py). See DECISION.MD.

Pure helpers only -- no I/O. Every module that buckets a trade for
learning MUST use these functions so the producer (strike_learning) and
the consumer (strike_select's historical-performance term) agree on keys.

Redis keys / streams owned by the new modules:
  md:strike:select                 (stream, existing; new fields added)
  md:capital:alloc                 (stream, existing; new fields added)
  md:journal:outcome               (stream, one row per closed paper/real trade)
  md:paper:open:{TRADINGSYMBOL}    (key, JSON of an open paper trade)
  md:learning:strike_stats         (key, JSON {bucket_key: BucketStats-dict})

Extended buckets (doc "What Your AI Should Learn": Expected Move, IV, OI,
Bid-Ask, Volume, Market Phase): the 4-part key is kept unchanged and an
8-part key 'REGIME|EM|STRIKE|DELTA|IV|OI|SPREAD|VOLOI' is added
(bucket_key_ext on outcome rows). Both live in md:learning:strike_stats;
a 4-part lookup never collides with an 8-part one, so old consumers and
old rows keep working. Consumers prefer the extended bucket once it has
enough samples and fall back to the 4-part one.
"""

from __future__ import annotations

from typing import Optional

STREAM_JOURNAL_OUTCOME = "md:journal:outcome"
PAPER_OPEN_PREFIX = "md:paper:open:"
LEARNING_STATS_KEY = "md:learning:strike_stats"


def strike_bucket(strike: float, atm: float, step: float, side: str) -> str:
    """
    Moneyness bucket relative to ATM, in strike steps, from the BUYER's view.
      CE: strike above ATM is OTM;  PE: strike below ATM is OTM.
    Returns "ATM", "OTM1".."OTM3", "ITM1".."ITM3" (|n| > 3 clipped to 3, suffix "+").
    """
    if step <= 0:
        return "ATM"
    n = int(round((float(strike) - float(atm)) / float(step)))
    if (side or "").upper() == "PE":
        n = -n
    if n == 0:
        return "ATM"
    kind = "OTM" if n > 0 else "ITM"
    k = abs(n)
    return f"{kind}{k}" if k <= 3 else f"{kind}3+"


def em_bucket(expected_move_pct: Optional[float]) -> str:
    """Expected move as % of spot -> coarse bucket."""
    if expected_move_pct is None:
        return "EM_NA"
    v = abs(float(expected_move_pct))
    if v < 0.5:
        return "EM_LT0.5"
    if v < 1.0:
        return "EM_0.5-1"
    if v < 2.0:
        return "EM_1-2"
    return "EM_GE2"


def delta_band(delta: Optional[float]) -> str:
    """|delta| -> 0.15-wide band label."""
    if delta is None:
        return "D_NA"
    d = abs(float(delta))
    edges = [0.0, 0.20, 0.35, 0.50, 0.65, 0.80, 1.01]
    for lo, hi in zip(edges, edges[1:]):
        if lo <= d < hi:
            return f"D_{lo:.2f}-{min(hi, 1.0):.2f}"
    return "D_NA"


def bucket_key(regime: str, em_b: str, strike_b: str, delta_b: str) -> str:
    """Canonical learning bucket key: 'REGIME|EM_BUCKET|STRIKE_BUCKET|DELTA_BAND'."""
    return "|".join([(regime or "NO_DATA").upper(), em_b, strike_b, delta_b])


def simple_bucket_key(side: str, strike_b: str, delta_b: str) -> str:
    """Coarse fallback bucket 'SIMPLE|SIDE|STRIKE_BUCKET|DELTA_BAND' (~40 buckets in all),
    so learning can switch on long before the 4-/8-part buckets have enough trades."""
    return "|".join(["SIMPLE", (side or "NA").upper(), strike_b or "NA", delta_b or "D_NA"])


def simple_key_from_bucket(base_key: str, side: str) -> str:
    """Simple key derived from a 4-part 'REGIME|EM|STRIKE|DELTA' key ('' if malformed)."""
    parts = (base_key or "").split("|")
    if len(parts) < 4 or not (side or "").strip():
        return ""
    return simple_bucket_key(side, parts[2], parts[3])


def _num(v) -> Optional[float]:
    try:
        if v is None or v == "":
            return None
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if x == x and x not in (float("inf"), float("-inf")) else None


def _band(v: Optional[float], edges, labels, prefix: str) -> str:
    if v is None:
        return f"{prefix}_NA"
    for hi, lab in zip(edges, labels):
        if v < hi:
            return f"{prefix}_{lab}"
    return f"{prefix}_{labels[-1]}"


def iv_bucket(iv_decimal) -> str:
    """Annualised IV (decimal, 0.18 = 18%) -> IV_LT15 / IV_15-25 / IV_25-40 / IV_40-60 / IV_GE60."""
    v = _num(iv_decimal)
    if v is not None and v <= 0:
        v = None
    return _band(None if v is None else v * 100.0, [15, 25, 40, 60],
                 ["LT15", "15-25", "25-40", "40-60", "GE60"], "IV")


def oi_bucket(oi) -> str:
    """Contract open interest (units, as Angel publishes) -> coarse log bands."""
    v = _num(oi)
    if v is not None and v < 0:
        v = None
    return _band(v, [1e5, 1e6, 5e6], ["LT100K", "100K-1M", "1M-5M", "GE5M"], "OI")


def spread_bucket(spread_pct) -> str:
    """Bid-ask spread % of mid -> SP_LT0.5 / SP_0.5-1 / SP_1-2 / SP_2-5 / SP_GE5."""
    v = _num(spread_pct)
    if v is not None and v < 0:
        v = None
    return _band(v, [0.5, 1.0, 2.0, 5.0], ["LT0.5", "0.5-1", "1-2", "2-5", "GE5"], "SP")


def volume_bucket(volume, oi) -> str:
    """Vol/OI ratio, the Liquidity Score doc's bands: <0.1 stale, 0.1-0.5 normal,
    0.5-1.5 active, >1.5 hot (VO_NA when either side is missing / OI is 0)."""
    vol, o = _num(volume), _num(oi)
    if vol is None or o is None or o <= 0 or vol < 0:
        return "VO_NA"
    return _band(vol / o, [0.1, 0.5, 1.5], ["LT0.1", "0.1-0.5", "0.5-1.5", "GE1.5"], "VO")


def ext_bucket_key(base_key: str, iv_b: str, oi_b: str, spread_b: str, vol_b: str) -> str:
    """8-part key = 4-part bucket_key + IV | OI | SPREAD | VOL/OI buckets."""
    return "|".join([base_key, iv_b, oi_b, spread_b, vol_b])


def ext_dims(iv_decimal=None, oi=None, spread_pct=None, volume=None) -> dict:
    """The four extra dimension labels as a dict (stored on outcome rows)."""
    return {
        "iv_bucket": iv_bucket(iv_decimal),
        "oi_bucket": oi_bucket(oi),
        "spread_bucket": spread_bucket(spread_pct),
        "volume_bucket": volume_bucket(volume, oi),
    }
