"""
Portfolio Intelligence (Module 21 upgrade) — thresholds and policy knobs.

Every value is a dataclass default; `IntelConfig.from_env()` lets the worker
override any of them with PI_<FIELD_NAME_UPPER> env vars (e.g.
PI_MIN_COVERAGE_PCT=70). Kept out of app/config.py on purpose (module-local).
All figures are starting points for paper trading, not recommended settings.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field, fields
from typing import Dict, Tuple

REGIMES: Tuple[str, ...] = ("LOW", "NORMAL", "HIGH", "EXTREME")
SEVERITY: Dict[str, int] = {"LOW": 0, "NORMAL": 1, "HIGH": 2, "EXTREME": 3}


@dataclass(frozen=True)
class IntelConfig:
    # ── Breadth ─────────────────────────────────────────────────────────
    fresh_max_age_sec: float = 60.0         # older eq observation = stale -> NOT counted (never "unchanged")
    unchanged_eps_pct: float = 0.0          # |ltp/prev_close - 1| * 100 <= eps -> unchanged
    short_windows_min: Tuple[int, ...] = (1, 5, 15)
    min_coverage_pct: float = 80.0          # below -> LOW_COVERAGE, breadth confidence reduced, recommender WAITs
    good_coverage_pct: float = 95.0         # between min and good -> PARTIAL_COVERAGE (REDUCE_SIZE)
    broad_breadth_pct: float = 40.0         # |breadth %| >= this = broad-based move
    weak_breadth_pct: float = 10.0          # |breadth %| < this = no clear participation
    divergence_lookback_min: float = 15.0
    divergence_min_index_pct: float = 0.15  # index must move at least this much over the lookback
    divergence_min_breadth_pts: float = 10.0  # ... while breadth % moves this many points the other way
    # ── Volatility regime ───────────────────────────────────────────────
    rv_window_bars: int = 30                # 1-min log returns for the intraday realised vol
    rv_short_bars: int = 5                  # short window for the vol-of-vol spike check
    rv_spike_ratio: float = 2.5             # short RV / long RV >= this = disorderly
    bars_per_year: float = 375.0 * 252.0    # NSE cash session minutes x trading days
    min_history_samples: int = 30           # own-history samples needed for a percentile
    pct_low: float = 25.0                   # percentile < pct_low -> LOW
    pct_high: float = 75.0                  # >= pct_high -> HIGH
    pct_extreme: float = 95.0               # >= pct_extreme -> EXTREME
    # India VIX absolute fallback bands (used only when VIX has < min_history_samples of own history)
    vix_low: float = 13.0
    vix_high: float = 20.0
    vix_extreme: float = 28.0
    disorderly_spread_pct: float = 3.0      # median candidate option spread % above this = disorderly
    # regime -> risk multiplier for sizing (Risk Management may apply it; it never raises a hard limit)
    risk_multiplier: Dict[str, float] = field(default_factory=lambda: {
        "LOW": 1.0, "NORMAL": 1.0, "HIGH": 0.75, "EXTREME": 0.5, "UNKNOWN": 0.75})
    # ── Recommender ─────────────────────────────────────────────────────
    # spec §18.3 shared rule (app/risk_management.deploy_budget, same as ICARE and the Capital
    # Allocation Engine): reserve = total capital x reserve_pct, B_new = min(avail - reserve, avail x U_max).
    # Defaults follow CAPITAL_RESERVE_PCT / CAPITAL_U_MAX_PCT unless PI_RESERVE_PCT / PI_U_MAX_PCT are set.
    reserve_pct: float = 20.0               # protected cash reserve (% of TOTAL capital)
    reserve_min: float = 0.0                # ... and never less than this (₹)
    u_max_pct: float = 80.0                 # max share of available funds deployable
    max_position_pct: float = 45.0          # one candidate <= this % of the new budget
    max_sector_pct: float = 60.0            # one sector <= this % of the new budget
    max_same_sector_positions: int = 2      # open + new positions per sector & direction
    # correlation (app/correlation_risk model, daily returns > intraday > sector proxy) + stress test
    max_correlated_positions: int = 2       # open + pending + new positions aligned with a candidate
    correlation_threshold: float = 0.6      # aligned rho at or above = the same bet
    stress_gap_pct: float = 25.0            # stops fill this % below their trigger in the stress test
    stress_limit_mult: float = 1.5          # stress loss > risk limit x this -> REDUCE_SIZE
    cluster_risk_pct: float = 60.0          # worst correlated cluster's stress loss > this % of the risk limit
    # regime -> max NEW positions this cycle (possible outcomes, not targets)
    regime_max_new: Dict[str, int] = field(default_factory=lambda: {
        "LOW": 3, "NORMAL": 5, "HIGH": 8, "EXTREME": 2, "UNKNOWN": 3})
    high_vol_narrow_max_new: int = 4        # HIGH regime without broad participation
    weak_breadth_max_new: int = 1
    min_candidate_score: float = 60.0       # below = not eligible
    low_vol_min_score: float = 75.0         # LOW regime: only the strongest confirmed setups
    extreme_min_score: float = 85.0
    risk_budget_warn_pct: float = 75.0      # >= this % of the portfolio risk budget used -> REDUCE_SIZE
    max_snapshot_age_sec: float = 120.0     # breadth / vol / exposure older than this = stale input
    model_version: str = "pi-1.0"

    @classmethod
    def from_env(cls, prefix: str = "PI_") -> "IntelConfig":
        kw = {}
        for f in fields(cls):
            raw = os.getenv(prefix + f.name.upper())
            if raw in (None, ""):
                continue
            default = getattr(cls, f.name, None) if not callable(f.default_factory) else f.default_factory()
            try:
                if isinstance(default, bool):
                    kw[f.name] = raw.strip().lower() in ("1", "true", "yes", "on")
                elif isinstance(default, int):
                    kw[f.name] = int(float(raw))
                elif isinstance(default, float):
                    kw[f.name] = float(raw)
                elif isinstance(default, tuple):
                    kw[f.name] = tuple(int(x) for x in raw.split(",") if x.strip())
                elif isinstance(default, dict):
                    vals = dict(default)
                    for part in raw.split(","):
                        k, _, v = part.partition("=")
                        if k.strip() and v.strip():
                            vals[k.strip().upper()] = type(next(iter(default.values())))(float(v))
                    kw[f.name] = vals
                else:
                    kw[f.name] = raw
            except (TypeError, ValueError):
                continue
        for name, shared in (("reserve_pct", "CAPITAL_RESERVE_PCT"), ("u_max_pct", "CAPITAL_U_MAX_PCT")):
            if name not in kw and os.getenv(shared, "").strip():
                try:
                    kw[name] = float(os.getenv(shared))
                except ValueError:
                    pass
        return cls(**kw)
