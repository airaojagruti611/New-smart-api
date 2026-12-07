"""
app/trade_structuring.py
───────────────────────
Trade Structuring Engine (execution decisions) — the layer after the
Expected Move Engine (prediction only), per the Word spec:

  1. Strike selection
        move_pct > 1.5  -> ITM
        move_pct > 0.5  -> ATM
        else            -> NO TRADE
     Delta filter 0.5 <= delta <= 0.7: the in-band candidate of the tier is preferred
     (pick_tier_candidate); with delta_hard (TRADE_STRUCT_DELTA_HARD=1, default) a
     contract outside the band is REJECTED (DELTA_OUT_OF_BAND), as the spec's
     "Delta Filter" reads.
  2. Stop loss
        Fixed SL  = 25% of premium
        Smart SL  = min(25% premium, below structure level)
                    -> the TIGHTER of the two risk distances. The structure
                    leg is the premium the option would have when the
                    underlying breaks the structure level (support for CE,
                    resistance for PE) by STRUCTURE_BUFFER_PCT, estimated
                    with delta: entry - |delta| x distance.
        Trailing    profit > 20% -> trail 10% below the peak premium;
                    gamma turning down -> tighten (TRAIL_TIGHT_PCT).
  3. Position sizing
        risk_per_trade = capital x 1%
        qty = risk / (premium x sl_pct)   (= risk / per-unit stop distance)
  4. Reject trade if
        confidence < 60  OR  expected_move < 0.5%  OR  delta > 0.85  OR  IV too high
        OR the forecast points the other way (spec: the Expected Move direction
        decides CE / PE -> a CE needs a positive expected move, a PE a negative
        one; DIRECTION_MISMATCH). Checked only when the signed move is supplied.

Units: move_pct and the IV cap are PERCENT / annualised DECIMAL as named;
Module 8 publishes expected_move_pct as a decimal (0.018 = 1.8%) — the
runner converts with move_pct_from_em().

"IV too high" has no number in the spec: default cap MAX_IV = 0.75
(75% annualised, TRADE_STRUCT_MAX_IV); an IV-rank cap (0..100) is applied
too when the caller supplies a rank.

Missing confidence / expected move / delta reject the trade (fail closed)
with an explicit MISSING_* reason: a structuring gate that cannot be
evaluated must not wave a trade through.

No I/O here.
"""

from __future__ import annotations

import math
import os
from dataclasses import asdict, dataclass, field
from typing import List, Optional, Sequence, Tuple
from .utils import env_float


@dataclass(frozen=True)
class StructConfig:
    min_confidence: float = 60.0
    min_move_pct: float = 0.5
    itm_move_pct: float = 1.5
    atm_move_pct: float = 0.5
    max_delta: float = 0.85
    delta_band: Tuple[float, float] = (0.5, 0.7)
    max_iv: float = 0.75                 # annualised decimal
    max_iv_rank: float = 90.0            # 0..100, only when a rank is supplied
    sl_pct: float = 25.0                 # % of premium
    structure_buffer_pct: float = 0.10   # % of spot beyond the structure level
    trail_trigger_pct: float = 20.0      # profit % that arms the trail
    trail_pct: float = 10.0
    trail_tight_pct: float = 5.0         # when gamma turns down
    risk_pct: float = 1.0                # % of capital per trade
    delta_hard: bool = True              # reject |delta| outside delta_band (spec "Delta Filter")

    @staticmethod
    def from_env() -> "StructConfig":
        d = StructConfig()
        return StructConfig(
            min_confidence=env_float("TRADE_STRUCT_MIN_CONFIDENCE", d.min_confidence),
            min_move_pct=env_float("TRADE_STRUCT_MIN_MOVE_PCT", d.min_move_pct),
            itm_move_pct=env_float("TRADE_STRUCT_ITM_MOVE_PCT", d.itm_move_pct),
            atm_move_pct=env_float("TRADE_STRUCT_ATM_MOVE_PCT", d.atm_move_pct),
            max_delta=env_float("TRADE_STRUCT_MAX_DELTA", d.max_delta),
            delta_band=(env_float("TRADE_STRUCT_DELTA_MIN", d.delta_band[0]), env_float("TRADE_STRUCT_DELTA_MAX", d.delta_band[1])),
            max_iv=env_float("TRADE_STRUCT_MAX_IV", d.max_iv),
            max_iv_rank=env_float("TRADE_STRUCT_MAX_IV_RANK", d.max_iv_rank),
            sl_pct=env_float("TRADE_STRUCT_SL_PCT", d.sl_pct),
            structure_buffer_pct=env_float("TRADE_STRUCT_STRUCTURE_BUFFER_PCT", d.structure_buffer_pct),
            trail_trigger_pct=env_float("TRADE_STRUCT_TRAIL_TRIGGER_PCT", d.trail_trigger_pct),
            trail_pct=env_float("TRADE_STRUCT_TRAIL_PCT", d.trail_pct),
            trail_tight_pct=env_float("TRADE_STRUCT_TRAIL_TIGHT_PCT", d.trail_tight_pct),
            risk_pct=env_float("TRADE_STRUCT_RISK_PCT", d.risk_pct),
            delta_hard=os.getenv("TRADE_STRUCT_DELTA_HARD", "1").strip() == "1",
        )


def _finite(v) -> Optional[float]:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def move_pct_from_em(expected_move_pct_decimal) -> Optional[float]:
    """Module 8 `expected_move_pct` (decimal, signed) -> absolute percent."""
    v = _finite(expected_move_pct_decimal)
    return None if v is None else abs(v) * 100.0


# ── 1. Strike tier ─────────────────────────────────────────────────────

def strike_tier(move_pct: Optional[float], cfg: StructConfig = StructConfig()) -> str:
    """Spec: > 1.5% ITM, > 0.5% ATM, else NO_TRADE."""
    if move_pct is None:
        return "NO_TRADE"
    m = abs(move_pct)
    if m > cfg.itm_move_pct:
        return "ITM"
    if m > cfg.atm_move_pct:
        return "ATM"
    return "NO_TRADE"


def bucket_matches_tier(strike_bucket: str, tier: str) -> bool:
    b = (strike_bucket or "").upper()
    if tier == "ITM":
        return b.startswith("ITM")
    if tier == "ATM":
        return b == "ATM"
    return False


def pick_tier_candidate(
    candidates: Sequence, tier: str, cfg: StructConfig = StructConfig()
) -> Optional[int]:
    """
    Index of the best-ranked candidate (input order = rank) whose moneyness
    bucket matches the tier; among those, one inside the spec delta band
    0.5..0.7 wins. None when no candidate matches (caller keeps its best).
    Candidates need `.strike_bucket` and `.delta`.
    """
    lo, hi = cfg.delta_band
    match = [i for i, c in enumerate(candidates) if bucket_matches_tier(getattr(c, "strike_bucket", ""), tier)]
    if not match:
        return None
    for i in match:
        d = _finite(getattr(candidates[i], "delta", None))
        if d is not None and lo <= abs(d) <= hi:
            return i
    return match[0]


def delta_in_band(delta, cfg: StructConfig = StructConfig()) -> bool:
    """|delta| inside the spec band (0.5..0.7). Unknown delta -> False."""
    d = _finite(delta)
    lo, hi = cfg.delta_band
    return d is not None and lo <= abs(d) <= hi


# ── 2. Stop loss ───────────────────────────────────────────────────────

def smart_stop_loss(
    entry_premium: float,
    side: str,
    spot: Optional[float],
    delta: Optional[float],
    structure_level: Optional[float],
    cfg: StructConfig = StructConfig(),
) -> Tuple[float, str]:
    """
    (stop premium, source). Fixed = entry x (1 - 25%). Structure = premium
    when spot breaks the structure level (+ buffer) estimated with delta.
    Smart SL = min(risk distances) -> max(stop prices). A level already on
    the wrong side of spot (no structure below a CE / above a PE) is ignored.
    """
    fixed = round(entry_premium * (1.0 - cfg.sl_pct / 100.0), 2)
    if None in (spot, delta, structure_level) or spot <= 0 or entry_premium <= 0:
        return fixed, "fixed_pct"
    s = (side or "").upper()
    buf = spot * cfg.structure_buffer_pct / 100.0
    if s == "CE":
        dist = spot - (structure_level - buf)
        valid = structure_level < spot
    elif s == "PE":
        dist = (structure_level + buf) - spot
        valid = structure_level > spot
    else:
        return fixed, "fixed_pct"
    if not valid or dist <= 0:
        return fixed, "fixed_pct"
    structure_sl = round(max(entry_premium - abs(delta) * dist, 0.0), 2)
    if structure_sl > fixed:
        return structure_sl, "structure"
    return fixed, "fixed_pct"


def trailing_stop(
    entry_premium: float,
    peak_premium: float,
    current_stop: float,
    gamma_turning_down: bool = False,
    cfg: StructConfig = StructConfig(),
) -> Tuple[float, bool]:
    """(new stop, trail_active). Arms when peak profit > 20%; trails 10% (5% if gamma turns down).
    Never loosens."""
    if entry_premium <= 0 or peak_premium <= 0:
        return current_stop, False
    profit_pct = (peak_premium - entry_premium) / entry_premium * 100.0
    if profit_pct <= cfg.trail_trigger_pct and not gamma_turning_down:
        return current_stop, False
    if profit_pct <= 0:
        return current_stop, False
    pct = cfg.trail_tight_pct if gamma_turning_down else cfg.trail_pct
    trail = round(peak_premium * (1.0 - pct / 100.0), 2)
    return max(current_stop, trail), True


# ── 3. Position sizing ─────────────────────────────────────────────────

def position_size(
    capital: Optional[float], entry_premium: float, stop_premium: float,
    lot_size: Optional[int] = None, cfg: StructConfig = StructConfig(),
) -> Tuple[Optional[int], Optional[float]]:
    """(quantity in units, rupee risk budget). qty = (capital x 1%) / (premium - stop),
    floored to whole lots when lot_size is known."""
    if capital is None or capital <= 0:
        return None, None
    risk = capital * cfg.risk_pct / 100.0
    per_unit = entry_premium - stop_premium
    if per_unit <= 0:
        return 0, round(risk, 2)
    qty = int(math.floor(risk / per_unit))
    if lot_size and lot_size > 0:
        qty = (qty // lot_size) * lot_size
    return qty, round(risk, 2)


# ── 4. Filters + full decision ─────────────────────────────────────────

@dataclass(frozen=True)
class StructInputs:
    side: str                                  # CE / PE
    confidence: Optional[float]                # 0..100 (Module 8, adjusted if available)
    move_pct: Optional[float]                  # absolute percent
    delta: Optional[float]
    iv: Optional[float] = None                 # annualised decimal
    iv_rank: Optional[float] = None            # 0..100
    entry_premium: Optional[float] = None
    spot: Optional[float] = None
    structure_level: Optional[float] = None    # support (CE) / resistance (PE)
    capital: Optional[float] = None
    lot_size: Optional[int] = None
    em_move_signed: Optional[float] = None     # Module 8 expected_move_pct (signed decimal)


@dataclass(frozen=True)
class StructDecision:
    trade: bool
    reject_reasons: List[str]
    strike_tier: str
    stop_loss: Optional[float]
    sl_source: str
    sl_pct: Optional[float]
    trail_trigger_premium: Optional[float]
    position_size: Optional[int]
    risk: Optional[float]
    flags: List[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


def reject_reasons(inp: StructInputs, cfg: StructConfig = StructConfig()) -> Tuple[List[str], List[str]]:
    """(reject reasons, flags). Spec section 4 filters."""
    out: List[str] = []
    flags: List[str] = []
    conf = _finite(inp.confidence)
    if conf is None:
        out.append("MISSING_CONFIDENCE")
    elif conf < cfg.min_confidence:
        out.append("LOW_CONFIDENCE")
    move = _finite(inp.move_pct)
    if move is None:
        out.append("MISSING_EXPECTED_MOVE")
    elif abs(move) < cfg.min_move_pct:
        out.append("SMALL_EXPECTED_MOVE")
    d = _finite(inp.delta)
    if d is None:
        out.append("MISSING_DELTA")
    elif abs(d) > cfg.max_delta:
        out.append("DELTA_TOO_HIGH")
    elif cfg.delta_hard and not delta_in_band(d, cfg):
        out.append("DELTA_OUT_OF_BAND")
    iv = _finite(inp.iv)
    if iv is None:
        flags.append("IV_UNCHECKED")
    elif iv > cfg.max_iv:
        out.append("IV_TOO_HIGH")
    rank = _finite(inp.iv_rank)
    if rank is not None and rank > cfg.max_iv_rank:
        out.append("IV_RANK_TOO_HIGH")
    signed = _finite(inp.em_move_signed)
    side = (inp.side or "").upper()
    if signed is not None and side in ("CE", "PE"):
        if (side == "CE" and signed <= 0) or (side == "PE" and signed >= 0):
            out.append("DIRECTION_MISMATCH")
    return out, flags


def structure_trade(inp: StructInputs, cfg: StructConfig = StructConfig()) -> StructDecision:
    reasons, flags = reject_reasons(inp, cfg)
    tier = strike_tier(_finite(inp.move_pct), cfg)
    if tier == "NO_TRADE" and "MISSING_EXPECTED_MOVE" not in reasons and "SMALL_EXPECTED_MOVE" not in reasons:
        reasons.append("NO_TRADE_TIER")
    sl = sl_src = sl_pct = trail_at = qty = risk = None
    sl_src = ""
    prem = _finite(inp.entry_premium)
    if prem is not None and prem > 0:
        sl, sl_src = smart_stop_loss(prem, inp.side, _finite(inp.spot), _finite(inp.delta),
                                     _finite(inp.structure_level), cfg)
        sl_pct = round((prem - sl) / prem * 100.0, 2)
        trail_at = round(prem * (1.0 + cfg.trail_trigger_pct / 100.0), 2)
        qty, risk = position_size(_finite(inp.capital), prem, sl, inp.lot_size, cfg)
    else:
        flags.append("NO_PREMIUM")
    return StructDecision(
        trade=not reasons, reject_reasons=reasons, strike_tier=tier,
        stop_loss=sl, sl_source=sl_src, sl_pct=sl_pct, trail_trigger_premium=trail_at,
        position_size=qty, risk=risk, flags=flags,
    )
