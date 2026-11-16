"""
Volatility-Regime Classifier (spec "Portfolio Exposure Monitor" §4). Pure, no I/O.

Each measurement is compared with ITS OWN history (percentile rank), not with
one fixed threshold for every stock:

  per stock   realised vol (annualised, 1-min log returns), ATM implied vol
  market      India VIX (own history; absolute bands only as a flagged fallback
              while VIX history is thin), median per-stock RV / IV percentile,
              sector RV percentile
  overlays    vol-of-vol spike (short RV / long RV), median candidate option spread

Percentile -> regime:  < pct_low LOW | < pct_high NORMAL | < pct_extreme HIGH | else EXTREME.
Market regime = regime of the MEAN of the available component percentiles,
raised to at least HIGH when any component is EXTREME, and to EXTREME when the
market is disorderly (RV spike or median spread above `disorderly_spread_pct`).
No component with enough history -> UNKNOWN (never silently NORMAL).

Output for risk sizing: `risk_multiplier` (<= 1, cuts risk only), `allow_new_entries`
(False only when disorderly) and `min_score` (entry eligibility tightening).
"""

from __future__ import annotations

import math
import statistics
from typing import Dict, List, Mapping, Optional, Sequence

from app.portfolio_intel.config import SEVERITY, IntelConfig


def _finite(v) -> Optional[float]:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def log_returns(closes: Sequence[float]) -> List[float]:
    out = []
    for a, b in zip(closes, closes[1:]):
        if a and b and a > 0 and b > 0:
            out.append(math.log(b / a))
    return out


def realised_vol(closes: Sequence[float], bars_per_year: float) -> Optional[float]:
    """Annualised realised vol (decimal, 0.20 = 20 %) from bar closes; None with < 3 valid closes."""
    r = log_returns(closes)
    if len(r) < 2:
        return None
    return statistics.stdev(r) * math.sqrt(bars_per_year)


def percentile_rank(value: Optional[float], history: Sequence[float], min_samples: int) -> Optional[float]:
    """% of own-history samples strictly below `value` (+ half the ties). None when history is too thin."""
    hist = [h for h in (_finite(x) for x in history) if h is not None]
    if value is None or len(hist) < max(1, min_samples):
        return None
    below = sum(1 for h in hist if h < value)
    ties = sum(1 for h in hist if h == value)
    return round((below + 0.5 * ties) / len(hist) * 100.0, 2)


def regime_from_percentile(pct: Optional[float], cfg: IntelConfig) -> str:
    if pct is None:
        return "UNKNOWN"
    if pct < cfg.pct_low:
        return "LOW"
    if pct < cfg.pct_high:
        return "NORMAL"
    if pct < cfg.pct_extreme:
        return "HIGH"
    return "EXTREME"


def vix_regime(vix: Optional[float], history: Sequence[float], cfg: IntelConfig) -> Dict[str, object]:
    """India VIX vs its own history; absolute bands (flagged VIX_ABSOLUTE_FALLBACK) while history is thin."""
    if vix is None or vix <= 0:
        return {"value": None, "percentile": None, "regime": "UNKNOWN", "source": "none"}
    pct = percentile_rank(vix, history, cfg.min_history_samples)
    if pct is not None:
        return {"value": vix, "percentile": pct, "regime": regime_from_percentile(pct, cfg), "source": "history"}
    if vix < cfg.vix_low:
        reg, pseudo = "LOW", cfg.pct_low / 2.0
    elif vix < cfg.vix_high:
        reg, pseudo = "NORMAL", (cfg.pct_low + cfg.pct_high) / 2.0
    elif vix < cfg.vix_extreme:
        reg, pseudo = "HIGH", (cfg.pct_high + cfg.pct_extreme) / 2.0
    else:
        reg, pseudo = "EXTREME", 99.0
    return {"value": vix, "percentile": pseudo, "regime": reg, "source": "absolute_fallback"}


def stock_vol(closes: Sequence[float], iv: Optional[float], rv_history: Sequence[float],
              iv_history: Sequence[float], cfg: IntelConfig) -> Dict[str, object]:
    """Per stock: RV (window + short), IV, own-history percentiles, regime, RV spike ratio."""
    win = list(closes)[-(cfg.rv_window_bars + 1):]
    rv = realised_vol(win, cfg.bars_per_year)
    rv_short = realised_vol(list(closes)[-(cfg.rv_short_bars + 1):], cfg.bars_per_year)
    iv = _finite(iv)
    iv = iv if iv is not None and iv > 0 else None
    rv_pct = percentile_rank(rv, rv_history, cfg.min_history_samples)
    iv_pct = percentile_rank(iv, iv_history, cfg.min_history_samples)
    comps = [p for p in (rv_pct, iv_pct) if p is not None]
    pct = round(sum(comps) / len(comps), 2) if comps else None
    spike = round(rv_short / rv, 3) if rv and rv_short is not None and rv > 0 else None
    return {
        "rv": None if rv is None else round(rv, 6),
        "rv_short": None if rv_short is None else round(rv_short, 6),
        "rv_spike_ratio": spike,
        "iv": iv,
        "iv_rv_spread": None if iv is None or rv is None else round(iv - rv, 6),
        "rv_percentile": rv_pct,
        "iv_percentile": iv_pct,
        "percentile": pct,
        "regime": regime_from_percentile(pct, cfg),
    }


def _median(xs: Sequence[Optional[float]]) -> Optional[float]:
    v = [x for x in xs if x is not None]
    return round(statistics.median(v), 4) if v else None


def classify_market(
    per_stock: Mapping[str, Mapping],
    vix: Optional[float],
    vix_history: Sequence[float],
    cfg: IntelConfig,
    sectors: Optional[Mapping[str, str]] = None,
    candidate_spreads: Sequence[float] = (),
    now_ms: int = 0,
) -> Dict[str, object]:
    """Market-level regime + sizing hints from per-stock vol, VIX and spread conditions."""
    v = vix_regime(_finite(vix), vix_history, cfg)
    rv_pct = _median([s.get("rv_percentile") for s in per_stock.values()])
    iv_pct = _median([s.get("iv_percentile") for s in per_stock.values()])
    components: Dict[str, Dict[str, object]] = {
        "vix": v,
        "realised_vol": {"percentile": rv_pct, "regime": regime_from_percentile(rv_pct, cfg),
                         "median_rv": _median([s.get("rv") for s in per_stock.values()])},
        "implied_vol": {"percentile": iv_pct, "regime": regime_from_percentile(iv_pct, cfg),
                        "median_iv": _median([s.get("iv") for s in per_stock.values()])},
    }
    pcts = [c["percentile"] for c in components.values() if c.get("percentile") is not None]
    flags: List[str] = []
    if v["source"] == "absolute_fallback":
        flags.append("VIX_ABSOLUTE_FALLBACK")
    if v["source"] == "none":
        flags.append("VIX_UNAVAILABLE")
    if not pcts:
        regime, composite = "UNKNOWN", None
        flags.append("INSUFFICIENT_HISTORY")
    else:
        composite = round(sum(pcts) / len(pcts), 2)
        regime = regime_from_percentile(composite, cfg)
        if any(c.get("regime") == "EXTREME" for c in components.values()) and SEVERITY[regime] < SEVERITY["HIGH"]:
            regime = "HIGH"
            flags.append("COMPONENT_EXTREME")

    spike = _median([s.get("rv_spike_ratio") for s in per_stock.values()])
    spread = _median(list(candidate_spreads))
    disorderly = []
    if spike is not None and spike >= cfg.rv_spike_ratio:
        disorderly.append("RV_SPIKE")
    if spread is not None and spread > cfg.disorderly_spread_pct:
        disorderly.append("WIDE_SPREADS")
    if disorderly:
        regime = "EXTREME"
        flags.extend(disorderly)

    sector_vol: Dict[str, Dict[str, object]] = {}
    if sectors:
        groups: Dict[str, List[Mapping]] = {}
        for sym, s in per_stock.items():
            groups.setdefault(sectors.get(sym) or "UNMAPPED", []).append(s)
        for k, rows in sorted(groups.items()):
            p = _median([r.get("percentile") for r in rows])
            sector_vol[k] = {"stocks": len(rows), "percentile": p, "regime": regime_from_percentile(p, cfg),
                             "median_rv": _median([r.get("rv") for r in rows])}

    min_score = cfg.min_candidate_score
    if regime == "LOW":
        min_score = cfg.low_vol_min_score
    elif regime == "EXTREME":
        min_score = cfg.extreme_min_score
    return {
        "ts_ms": now_ms,
        "regime": regime,
        "composite_percentile": composite,
        "components": components,
        "disorderly": bool(disorderly),
        "rv_spike_ratio": spike,
        "median_spread_pct": spread,
        "risk_multiplier": cfg.risk_multiplier.get(regime, 1.0),
        "allow_new_entries": not disorderly,
        "min_score": min_score,
        "stocks_measured": sum(1 for s in per_stock.values() if s.get("rv") is not None),
        "stocks_with_history": sum(1 for s in per_stock.values() if s.get("percentile") is not None),
        "sectors": sector_vol,
        "flags": flags,
        "model_version": cfg.model_version,
    }
