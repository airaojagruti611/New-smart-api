"""
app/greeks_regime.py
───────────────────────
Module 9 (Greeks Regime Prediction) — per-UNDERLYING 4-phase scoring
engine + Greeks Participation Score. Complements app/greeks_phase.py
(per-contract Markup entry / Distribution exit state machine).

Inputs are two snapshots of the underlying's ATM CE and ATM PE (delta,
gamma, theta, vega, IV, OI) plus spot: a lookback baseline and "now".
Changes over the lookback become features; every metric gives 0..1
evidence for each phase, and the spec's weight matrix combines them:

  | Metric | Accumulation | Markup | Distribution | Markdown |
  | Delta  |     10%      |  35%   |     20%      |   35%    |
  | Gamma  |     30%      |  25%   |     10%      |   35%    |
  | Vega   |     20%      |  20%   |     25%      |   35%    |
  | Theta  |     20%      |  10%   |     35%      |   15%    |
  | OI     |     20%      |  10%   |     10%      |   20%    |

The Markdown column sums to 140% in the spec; each column is normalised
by its own sum so all four phase scores are on the same 0..100 scale
(otherwise Markdown would win every tie by construction).

"The highest score determines the current regime." A score below
MIN_PHASE_SCORE is NEUTRAL. Phase 4 Markdown is ALSO fired by its explicit
rule (put |delta| up AND call delta collapsing AND put OI up), which
overrides the argmax — that is the spec's defining Markdown signature.

Phase outputs (spec "Module Output" blocks):
  Accumulation -> accumulation_probability, breakout_readiness
  Markup       -> trend_strength, momentum_score, premium_expansion
  Distribution -> distribution_probability, exit_readiness
  Markdown     -> markdown_probability

Greeks Participation Score (spec "refinement"): Greeks do not replace the
other modules, they raise or lower confidence. Direction-aware 0..100
(50 = neutral) built from:
  Delta -> is directional conviction increasing?        (30%)
  Gamma -> is the option becoming more sensitive?        (20%)
  Vega  -> is the market pricing in more volatility?     (20%)
  Theta -> is holding becoming more expensive? (negative) (15%)
  OI+IV -> adding positions (OI up) vs repricing only     (15%)
adjust_confidence() scales a 0..100 confidence by up to +/-GPS_MAX_ADJ.

Units: delta changes are in delta points (|delta|, so puts compare on
magnitude), gamma/IV/theta/OI changes in percent, price change in percent.
Missing inputs give None evidence (never 0); a phase with no evidence
at all scores None.

No I/O here — Redis wiring lives in run_greeks_regime.py.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Deque, Dict, List, Optional, Tuple

from collections import deque
from .utils import env_float


PHASES = ("ACCUMULATION", "MARKUP", "DISTRIBUTION", "MARKDOWN")
METRICS = ("delta", "gamma", "vega", "theta", "oi")

# Spec scoring matrix (percent). Columns normalised by their own sums.
PHASE_WEIGHTS: Dict[str, Dict[str, float]] = {
    "ACCUMULATION": {"delta": 10, "gamma": 30, "vega": 20, "theta": 20, "oi": 20},
    "MARKUP": {"delta": 35, "gamma": 25, "vega": 20, "theta": 10, "oi": 10},
    "DISTRIBUTION": {"delta": 20, "gamma": 10, "vega": 25, "theta": 35, "oi": 10},
    "MARKDOWN": {"delta": 35, "gamma": 35, "vega": 35, "theta": 15, "oi": 20},
}

# Feature spans (value at which evidence saturates at 1.0) over the 5-minute
# lookback. Calibrated on the 2026-12-04 session (44,752 snapshots): the old
# spans (delta 0.15, gamma 20 %, IV 10 %, price 1 %, OI 10 %) were 6-15x the
# 99th-percentile 5-minute change, so every "movement" leg read ~0 and the
# "calm" legs won -> ACCUMULATION 89 % of the time, MARKUP 0 %. New spans sit
# near the top ~1-2 % of real 5-minute moves (p99: delta 0.025, gamma 2.2 %,
# IV 2.1 %, theta 2.2 %, OI 3.1 %, price 0.32 %).
DELTA_SPAN = env_float("GREEKS_REGIME_DELTA_SPAN", 0.025)         # delta points
DELTA_SLOW_MAX = env_float("GREEKS_REGIME_DELTA_SLOW_MAX", 0.02)  # accumulation: |chg| below this is "slow"
GAMMA_SPAN_PCT = env_float("GREEKS_REGIME_GAMMA_SPAN_PCT", 2.0)
IV_SPAN_PCT = env_float("GREEKS_REGIME_IV_SPAN_PCT", 2.0)
IV_STABLE_LO_PCT = env_float("GREEKS_REGIME_IV_STABLE_LO_PCT", -0.5)
IV_STABLE_HI_PCT = env_float("GREEKS_REGIME_IV_STABLE_HI_PCT", 1.0)
THETA_SPAN_PCT = env_float("GREEKS_REGIME_THETA_SPAN_PCT", 2.0)
OI_SPAN_PCT = env_float("GREEKS_REGIME_OI_SPAN_PCT", 3.0)
PRICE_QUIET_PCT = env_float("GREEKS_REGIME_PRICE_QUIET_PCT", 0.10)
PRICE_TREND_PCT = env_float("GREEKS_REGIME_PRICE_TREND_PCT", 0.30)
# Accumulation must show actual BUILDING (gamma rising or OI rising with flat
# price) — calm alone is not accumulation. Below this build evidence it cannot
# be chosen as the regime (scores are still published).
ACC_MIN_BUILD = env_float("GREEKS_REGIME_ACC_MIN_BUILD", 0.5)
HIGH_DELTA_LO = env_float("GREEKS_REGIME_HIGH_DELTA_LO", 0.70)
HIGH_DELTA_HI = env_float("GREEKS_REGIME_HIGH_DELTA_HI", 0.90)
MIN_PHASE_SCORE = env_float("GREEKS_REGIME_MIN_SCORE", 40.0)

# Explicit Markdown rule (spec Phase 4): all three legs required.
MARKDOWN_PUT_DELTA_UP = env_float("GREEKS_REGIME_MD_PUT_DELTA_UP", 0.015)
MARKDOWN_CALL_DELTA_DOWN = env_float("GREEKS_REGIME_MD_CALL_DELTA_DOWN", 0.015)
MARKDOWN_PUT_OI_UP_PCT = env_float("GREEKS_REGIME_MD_PUT_OI_UP_PCT", 1.5)

# Greeks Participation Score.
GPS_WEIGHTS: Dict[str, float] = {"delta": 0.30, "gamma": 0.20, "vega": 0.20, "theta": 0.15, "oi_iv": 0.15}
GPS_MAX_ADJ = env_float("GREEKS_GPS_MAX_ADJ", 0.20)   # +/-20% of confidence at GPS 100 / 0


def _clip(v: float, lo: float = 0.0, hi: float = 1.0) -> float:
    return max(lo, min(hi, v))


def ramp(v: Optional[float], lo: float, hi: float) -> Optional[float]:
    """0 at lo, 1 at hi (linear, clipped). None stays None."""
    if v is None:
        return None
    if hi == lo:
        return 1.0 if v >= hi else 0.0
    return _clip((v - lo) / (hi - lo))


def _pct(curr: Optional[float], prev: Optional[float]) -> Optional[float]:
    if curr is None or prev is None or prev == 0:
        return None
    return (curr - prev) / abs(prev) * 100.0


def _mean(*vals: Optional[float]) -> Optional[float]:
    xs = [v for v in vals if v is not None]
    return sum(xs) / len(xs) if xs else None


def _avg_parts(parts: List[Tuple[Optional[float], float]]) -> Optional[float]:
    """Weighted mean over the non-None parts; None if every part is missing."""
    num = den = 0.0
    for v, w in parts:
        if v is None:
            continue
        num += v * w
        den += w
    return num / den if den > 0 else None


# ── Inputs ─────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class SideGreeks:
    """One ATM contract. delta keeps its sign (PE negative); None = missing."""
    tradingsymbol: str = ""
    delta: Optional[float] = None
    gamma: Optional[float] = None
    theta: Optional[float] = None
    vega: Optional[float] = None
    iv: Optional[float] = None
    oi: Optional[float] = None


@dataclass(frozen=True)
class RegimeSnapshot:
    ts_ms: int
    spot: Optional[float]
    ce: SideGreeks = field(default_factory=SideGreeks)
    pe: SideGreeks = field(default_factory=SideGreeks)


@dataclass(frozen=True)
class RegimeFeatures:
    ce_delta: Optional[float]          # |delta| now
    pe_delta: Optional[float]          # |delta| now
    ce_delta_chg: Optional[float]      # |delta| change, delta points
    pe_delta_chg: Optional[float]
    ce_gamma_pct: Optional[float]
    pe_gamma_pct: Optional[float]
    gamma_pct: Optional[float]         # mean of sides
    iv_pct: Optional[float]            # mean of sides
    theta_pct: Optional[float]         # |theta| change %, mean of sides (+ = decay accelerating)
    ce_oi_pct: Optional[float]
    pe_oi_pct: Optional[float]
    total_oi_pct: Optional[float]
    price_pct: Optional[float]

    def to_dict(self) -> dict:
        return asdict(self)


def _same_contract(a: SideGreeks, b: SideGreeks) -> bool:
    # A strike roll (new ATM) makes Greek changes meaningless.
    return not a.tradingsymbol or not b.tradingsymbol or a.tradingsymbol == b.tradingsymbol


def compute_features(prev: RegimeSnapshot, curr: RegimeSnapshot) -> RegimeFeatures:
    def side(p: SideGreeks, c: SideGreeks):
        if not _same_contract(p, c):
            return None, None, None, None, None
        dchg = None
        if p.delta is not None and c.delta is not None:
            dchg = abs(c.delta) - abs(p.delta)
        tpct = None
        if p.theta is not None and c.theta is not None:
            tpct = _pct(abs(c.theta), abs(p.theta))
        return dchg, _pct(c.gamma, p.gamma), _pct(c.iv, p.iv), tpct, _pct(c.oi, p.oi)

    ce_d, ce_g, ce_iv, ce_t, ce_oi = side(prev.ce, curr.ce)
    pe_d, pe_g, pe_iv, pe_t, pe_oi = side(prev.pe, curr.pe)

    tot_prev = tot_curr = None
    if _same_contract(prev.ce, curr.ce) and _same_contract(prev.pe, curr.pe):
        if None not in (prev.ce.oi, prev.pe.oi, curr.ce.oi, curr.pe.oi):
            tot_prev = prev.ce.oi + prev.pe.oi
            tot_curr = curr.ce.oi + curr.pe.oi

    return RegimeFeatures(
        ce_delta=None if curr.ce.delta is None else abs(curr.ce.delta),
        pe_delta=None if curr.pe.delta is None else abs(curr.pe.delta),
        ce_delta_chg=ce_d,
        pe_delta_chg=pe_d,
        ce_gamma_pct=ce_g,
        pe_gamma_pct=pe_g,
        gamma_pct=_mean(ce_g, pe_g),
        iv_pct=_mean(ce_iv, pe_iv),
        theta_pct=_mean(ce_t, pe_t),
        ce_oi_pct=ce_oi,
        pe_oi_pct=pe_oi,
        total_oi_pct=_pct(tot_curr, tot_prev),
        price_pct=_pct(curr.spot, prev.spot),
    )


# ── Per-phase evidence (0..1 per metric) ───────────────────────────────

def _quiet(price_pct: Optional[float]) -> Optional[float]:
    if price_pct is None:
        return None
    return 1.0 - _clip(abs(price_pct) / PRICE_QUIET_PCT)


def evidence(f: RegimeFeatures) -> Dict[str, Dict[str, Optional[float]]]:
    neg = (lambda v: None if v is None else -v)
    max_dchg = None
    if f.ce_delta_chg is not None or f.pe_delta_chg is not None:
        max_dchg = max(abs(v) for v in (f.ce_delta_chg, f.pe_delta_chg) if v is not None)
    quiet = _quiet(f.price_pct)

    acc = {
        # "Delta changes slowly. No sudden jumps."
        "delta": None if max_dchg is None else 1.0 - _clip(max_dchg / DELTA_SLOW_MAX),
        # "Gamma is usually increasing" (near-ATM)
        "gamma": ramp(f.gamma_pct, 0.0, GAMMA_SPAN_PCT),
        # "Vega stable or slowly rising"
        "vega": None if f.iv_pct is None else (
            1.0 if IV_STABLE_LO_PCT <= f.iv_pct <= IV_STABLE_HI_PCT
            else 1.0 - _clip((abs(f.iv_pct) - IV_STABLE_HI_PCT) / IV_SPAN_PCT)
        ),
        # "Theta decay dominates because the market is not moving much"
        "theta": quiet,
        # "OI increasing, price flat"
        "oi": None if f.total_oi_pct is None or quiet is None
        else ramp(f.total_oi_pct, 0.0, OI_SPAN_PCT) * quiet,
    }
    markup = {
        # "Call delta rises rapidly"
        "delta": ramp(f.ce_delta_chg, 0.0, DELTA_SPAN),
        # "Initially high, later begins falling" -> full while not falling
        "gamma": None if f.ce_gamma_pct is None and f.gamma_pct is None
        else _clip(1.0 + (f.ce_gamma_pct if f.ce_gamma_pct is not None else f.gamma_pct) / GAMMA_SPAN_PCT),
        # "Usually rises. IV expands."
        "vega": ramp(f.iv_pct, 0.0, IV_SPAN_PCT),
        # "Delta and Vega gains outweigh Theta" -> price trending up
        "theta": ramp(f.price_pct, 0.0, PRICE_TREND_PCT),
        # "Call OI often increases. Put OI may unwind."
        "oi": _avg_parts([(ramp(f.ce_oi_pct, 0.0, OI_SPAN_PCT), 1.0),
                          (ramp(neg(f.pe_oi_pct), 0.0, OI_SPAN_PCT), 1.0)]),
    }
    dist = {
        # "Very high ... if Delta starts falling while price stalls"
        "delta": _avg_parts([(ramp(f.ce_delta, HIGH_DELTA_LO, HIGH_DELTA_HI), 1.0),
                             (ramp(neg(f.ce_delta_chg), 0.0, DELTA_SPAN), 1.0)]),
        # "Low. Deep ITM options don't react"
        "gamma": ramp(neg(f.gamma_pct), 0.0, GAMMA_SPAN_PCT),
        # "Often decreases. IV contracts."
        "vega": ramp(neg(f.iv_pct), 0.0, IV_SPAN_PCT),
        # "Theta accelerates"
        "theta": ramp(f.theta_pct, 0.0, THETA_SPAN_PCT),
        # "Long unwinding or short build-up" on calls
        "oi": None if f.ce_oi_pct is None else max(
            ramp(-f.ce_oi_pct, 0.0, OI_SPAN_PCT),
            ramp(f.ce_oi_pct, 0.0, OI_SPAN_PCT) * (ramp(-(f.price_pct or 0.0), -PRICE_QUIET_PCT, 0.0) or 0.0),
        ),
    }
    markdown = {
        # "Put Delta rises. Call Delta collapses."
        "delta": _avg_parts([(ramp(f.pe_delta_chg, 0.0, DELTA_SPAN), 1.0),
                             (ramp(neg(f.ce_delta_chg), 0.0, DELTA_SPAN), 1.0)]),
        # "ATM puts often show rising Gamma"
        "gamma": ramp(f.pe_gamma_pct, 0.0, GAMMA_SPAN_PCT),
        # "Often increases sharply during fast declines"
        "vega": ramp(f.iv_pct, 0.0, IV_SPAN_PCT),
        # "Still negative" for buyers -> price falling
        "theta": ramp(neg(f.price_pct), 0.0, PRICE_TREND_PCT),
        # "Put OI usually increases. Call OI may unwind."
        "oi": _avg_parts([(ramp(f.pe_oi_pct, 0.0, OI_SPAN_PCT), 1.0),
                          (ramp(neg(f.ce_oi_pct), 0.0, OI_SPAN_PCT), 1.0)]),
    }
    return {"ACCUMULATION": acc, "MARKUP": markup, "DISTRIBUTION": dist, "MARKDOWN": markdown}


def phase_score(ev: Dict[str, Optional[float]], weights: Dict[str, float]) -> Optional[float]:
    """0..100. Weights are renormalised over the metrics that have evidence."""
    num = den = 0.0
    for m, w in weights.items():
        v = ev.get(m)
        if v is None:
            continue
        num += w * v
        den += w
    return None if den <= 0 else round(100.0 * num / den, 2)


def markdown_rule(f: RegimeFeatures) -> bool:
    """Spec Phase 4 signature: put delta up AND call delta collapse AND put OI up."""
    return (
        f.pe_delta_chg is not None and f.pe_delta_chg >= MARKDOWN_PUT_DELTA_UP
        and f.ce_delta_chg is not None and f.ce_delta_chg <= -MARKDOWN_CALL_DELTA_DOWN
        and f.pe_oi_pct is not None and f.pe_oi_pct >= MARKDOWN_PUT_OI_UP_PCT
    )


# ── Greeks Participation Score ─────────────────────────────────────────

def _signed(v: Optional[float], span: float) -> Optional[float]:
    return None if v is None else _clip(v / span, -1.0, 1.0)


def participation_components(f: RegimeFeatures, direction: str) -> Dict[str, Optional[float]]:
    """Each component in -1..+1 from the trade direction's view (bullish = calls)."""
    d = (direction or "").strip().lower()
    bull = d.startswith("bull") or d in ("ce", "call", "buy call", "long")
    bear = d.startswith("bear") or d in ("pe", "put", "buy put", "short")
    if not (bull or bear):
        return {k: None for k in GPS_WEIGHTS}
    own_d, other_d = (f.ce_delta_chg, f.pe_delta_chg) if bull else (f.pe_delta_chg, f.ce_delta_chg)
    conv = None
    if own_d is not None or other_d is not None:
        conv = (own_d or 0.0) - (other_d or 0.0)
    own_gamma = f.ce_gamma_pct if bull else f.pe_gamma_pct
    if own_gamma is None:
        own_gamma = f.gamma_pct
    oi_iv = None
    if f.total_oi_pct is not None:
        oi_iv = _signed(f.total_oi_pct, OI_SPAN_PCT)
        if f.iv_pct is not None and f.iv_pct > 0 and f.total_oi_pct <= 0:
            oi_iv = min(oi_iv, -0.5)   # IV up without new positions = repricing, not participation
    return {
        "delta": _signed(conv, 2.0 * DELTA_SPAN),
        "gamma": _signed(own_gamma, GAMMA_SPAN_PCT),
        "vega": _signed(f.iv_pct, IV_SPAN_PCT),
        "theta": None if f.theta_pct is None else -_signed(f.theta_pct, THETA_SPAN_PCT),
        "oi_iv": oi_iv,
    }


def participation_score(f: RegimeFeatures, direction: str) -> Optional[float]:
    """0..100, 50 = neutral; None when direction is neutral or no component is available."""
    comps = participation_components(f, direction)
    num = den = 0.0
    for k, w in GPS_WEIGHTS.items():
        v = comps.get(k)
        if v is None:
            continue
        num += w * v
        den += w
    if den <= 0:
        return None
    return round(50.0 + 50.0 * num / den, 2)


def adjust_confidence(confidence: Optional[float], gps: Optional[float], max_adj: float = GPS_MAX_ADJ) -> Optional[float]:
    """Scale confidence by 1 + max_adj x (GPS - 50) / 50, clipped 0..100. GPS None -> unchanged."""
    if confidence is None:
        return None
    if gps is None:
        return float(confidence)
    factor = 1.0 + max_adj * (_clip(gps, 0.0, 100.0) - 50.0) / 50.0
    return round(_clip(float(confidence) * factor, 0.0, 100.0), 2)


# ── Classification ─────────────────────────────────────────────────────

@dataclass(frozen=True)
class RegimeResult:
    regime: str                                  # one of PHASES / NEUTRAL / NO_DATA
    scores: Dict[str, Optional[float]]           # phase -> 0..100
    probabilities: Dict[str, Optional[float]]    # phase -> 0..1 (score share)
    markdown_rule: bool
    accumulation_probability: Optional[float]    # 0..100
    breakout_readiness: Optional[float]
    trend_strength: Optional[float]
    momentum_score: Optional[float]
    premium_expansion: Optional[float]
    distribution_probability: Optional[float]
    exit_readiness: Optional[float]
    markdown_probability: Optional[float]
    gps_bullish: Optional[float]
    gps_bearish: Optional[float]
    features: RegimeFeatures
    reason: str

    def to_dict(self) -> dict:
        return asdict(self)


def _scaled(v: Optional[float]) -> Optional[float]:
    return None if v is None else round(100.0 * v, 2)


def classify(f: RegimeFeatures, min_score: float = MIN_PHASE_SCORE) -> RegimeResult:
    ev = evidence(f)
    scores = {p: phase_score(ev[p], PHASE_WEIGHTS[p]) for p in PHASES}
    known = {p: s for p, s in scores.items() if s is not None}
    total = sum(known.values())
    probs = {p: (None if s is None else (round(s / total, 4) if total > 0 else 0.0)) for p, s in scores.items()}
    rule = markdown_rule(f)

    acc_ev = ev["ACCUMULATION"]
    # Gamma rises mechanically when IV falls (ATM gamma ~ 1/IV): that is repricing,
    # not building. Spec: accumulation has vega "stable or slowly rising".
    gamma_build = acc_ev.get("gamma") if (f.iv_pct is None or f.iv_pct >= IV_STABLE_LO_PCT) else None
    builds = [v for v in (gamma_build, acc_ev.get("oi")) if v is not None]
    acc_build = max(builds) if builds else None
    eligible = dict(known)
    if "ACCUMULATION" in eligible and (acc_build is None or acc_build < ACC_MIN_BUILD):
        eligible.pop("ACCUMULATION")          # calm without building -> not accumulation

    if not known:
        regime, reason = "NO_DATA", "no_features"
    elif rule:
        regime, reason = "MARKDOWN", "markdown_rule:put_delta_up+call_delta_collapse+put_oi_up"
    elif not eligible:
        regime, reason = "NEUTRAL", "calm_without_building"
    else:
        best = max(eligible, key=lambda p: (eligible[p], -PHASES.index(p)))
        if eligible[best] < min_score:
            regime, reason = "NEUTRAL", f"top_score_below_min({best}={eligible[best]})"
        else:
            regime, reason = best, f"argmax({best}={eligible[best]})"

    acc, mk, di = ev["ACCUMULATION"], ev["MARKUP"], ev["DISTRIBUTION"]
    return RegimeResult(
        regime=regime,
        scores=scores,
        probabilities=probs,
        markdown_rule=rule,
        accumulation_probability=None if probs["ACCUMULATION"] is None else round(100 * probs["ACCUMULATION"], 2),
        # Breakout readiness: gamma building + OI accumulating + IV starting to lift.
        breakout_readiness=_scaled(_avg_parts([
            (acc["gamma"], 0.4), (acc["oi"], 0.3), (ramp(f.iv_pct, 0.0, IV_STABLE_HI_PCT), 0.3)])),
        trend_strength=scores["MARKUP"],
        momentum_score=_scaled(_avg_parts([(mk["delta"], 0.6), (mk["gamma"], 0.4)])),
        premium_expansion=_scaled(_avg_parts([(mk["vega"], 0.6), (mk["delta"], 0.4)])),
        distribution_probability=None if probs["DISTRIBUTION"] is None else round(100 * probs["DISTRIBUTION"], 2),
        # Exit readiness: delta rolling over + IV crush + theta acceleration.
        exit_readiness=_scaled(_avg_parts([(di["delta"], 0.4), (di["vega"], 0.3), (di["theta"], 0.3)])),
        markdown_probability=None if probs["MARKDOWN"] is None else round(100 * probs["MARKDOWN"], 2),
        gps_bullish=participation_score(f, "bullish"),
        gps_bearish=participation_score(f, "bearish"),
        features=f,
        reason=reason,
    )


# ── Stateful per-underlying tracker (time passed in, no clock) ─────────

class GreeksRegimeTracker:
    """Keeps a rolling window of snapshots; compares now vs the oldest within lookback."""

    def __init__(self, lookback_ms: int = 300_000, min_span_ms: int = 30_000, maxlen: int = 512):
        self.lookback_ms = lookback_ms
        self.min_span_ms = min_span_ms
        self._hist: Deque[RegimeSnapshot] = deque(maxlen=maxlen)

    def baseline(self, now: RegimeSnapshot) -> Optional[RegimeSnapshot]:
        """Oldest snapshot within lookback whose ATM contracts match `now` (strike roll resets)."""
        for s in self._hist:
            if now.ts_ms - s.ts_ms > self.lookback_ms:
                continue
            if now.ts_ms - s.ts_ms < self.min_span_ms:
                return None
            if _same_contract(s.ce, now.ce) and _same_contract(s.pe, now.pe):
                return s
        return None

    def update(self, snap: RegimeSnapshot) -> Optional[RegimeResult]:
        while self._hist and snap.ts_ms - self._hist[0].ts_ms > self.lookback_ms:
            self._hist.popleft()
        base = self.baseline(snap)
        self._hist.append(snap)
        if base is None:
            return None
        return classify(compute_features(base, snap))
