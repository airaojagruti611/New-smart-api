"""
app/correlation_risk.py
───────────────────────
Spec §18.8 — correlation engine for portfolio-level risk. No I/O.

Five bullish banking trades are ONE bet on the banking sector. Before ICARE sizes a
new trade, the premium already deployed in positions that move WITH it is summed and
capped:

  rho(a, b)        source "returns": Pearson correlation of DAILY log returns over the last
                   `lookback` common sessions (md:candles:1d closes), when >= `min_overlap`
                   exist — primary: the horizon that matches holding a position.
                   Fallbacks, in order (degrades gracefully):
                     "intraday"  1-minute return correlation from run_correlation.py
                                 (md:correlation:matrix:latest) when the doc is fresh
                                 (<= `intraday_max_age_sec`) and the pair has >= `intraday_min_samples`
                                 common bars (`intraday_pairs`). 1-minute returns understate
                                 co-movement (Epps effect), hence only a fallback.
                     "sector"    same sector -> `sector_default` (0.6)
                     "unknown"   -> not counted, flagged.
  direction        CE = long the underlying (+1), PE = short (-1).
  aligned          rho x d_new x d_open  (a PE on a correlated stock is the same bet as a
                   CE on an inversely-correlated one).
  correlated exp.  sum over open / pending positions with aligned >= `threshold` of
                   aligned x premium deployed. Opposite bets are NOT netted: two long
                   options can both lose their premium.
  L_correlation    floor((capital x max_correlated_pct - correlated exp.) / cost per lot)
"""

from __future__ import annotations

import math
import os
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple


@dataclass(frozen=True)
class CorrelationConfig:
    lookback: int = 60
    min_overlap: int = 20
    threshold: float = 0.6
    sector_default: float = 0.6
    max_correlated_pct: float = 40.0      # % of capital in positions aligned with the new one
    intraday_enabled: bool = True         # 1-minute matrix fallback (run_correlation.py)
    intraday_min_samples: int = 30        # common 1-minute bars behind a pair's value
    intraday_max_age_sec: float = 300.0   # matrix doc older than this is ignored

    @staticmethod
    def from_env() -> "CorrelationConfig":
        d = CorrelationConfig()

        def f(name: str, default: float) -> float:
            try:
                return float(os.getenv(name, str(default)))
            except ValueError:
                return default

        return CorrelationConfig(
            lookback=int(f("RISK_CORR_LOOKBACK", d.lookback)),
            min_overlap=int(f("RISK_CORR_MIN_OVERLAP", d.min_overlap)),
            threshold=f("RISK_CORR_THRESHOLD", d.threshold),
            sector_default=f("RISK_CORR_SECTOR_DEFAULT", d.sector_default),
            max_correlated_pct=f("RISK_MAX_CORRELATED_EXPOSURE_PCT", d.max_correlated_pct),
            intraday_enabled=os.getenv("RISK_CORR_INTRADAY", "1") == "1",
            intraday_min_samples=int(f("RISK_CORR_INTRADAY_MIN_SAMPLES", d.intraday_min_samples)),
            intraday_max_age_sec=f("RISK_CORR_INTRADAY_MAX_AGE_SEC", d.intraday_max_age_sec),
        )


def log_returns(closes: Sequence[Tuple[int, float]]) -> Dict[int, float]:
    """{ts: ln(c_t / c_t-1)} from oldest-first (ts, close) pairs; non-positive closes are skipped."""
    out: Dict[int, float] = {}
    prev = None
    for ts, c in closes:
        if c is None or not math.isfinite(c) or c <= 0:
            prev = None
            continue
        if prev is not None:
            out[int(ts)] = math.log(c / prev)
        prev = c
    return out


def pearson(xs: Sequence[float], ys: Sequence[float]) -> Optional[float]:
    n = len(xs)
    if n < 2 or n != len(ys):
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    if sxx <= 0 or syy <= 0:
        return None
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    return max(-1.0, min(1.0, sxy / math.sqrt(sxx * syy)))


def return_correlation(
    a: Mapping[int, float], b: Mapping[int, float], lookback: int = 60, min_overlap: int = 20,
) -> Optional[float]:
    """rho over the last `lookback` common timestamps; None below `min_overlap`."""
    common = sorted(set(a) & set(b))[-lookback:] if lookback > 0 else sorted(set(a) & set(b))
    if len(common) < max(min_overlap, 2):
        return None
    r = pearson([a[t] for t in common], [b[t] for t in common])
    return None if r is None else round(r, 4)


def _num(v) -> Optional[float]:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def intraday_pairs(doc, now_ms: int, cfg: CorrelationConfig = CorrelationConfig()) -> Dict[Tuple[str, str], float]:
    """
    md:correlation:matrix:latest {ts_ms, matrix: {A: {B: rho}}, samples: {A: {B: n}}, min_overlap}
    -> {(A, B) sorted: rho} for the pairs usable as a fallback: doc fresh (<= intraday_max_age_sec)
    and n >= intraday_min_samples (n = the pair's `samples`, else the publisher's `min_overlap`
    guarantee; unknown -> unusable). {} when disabled / missing / stale.
    """
    if not cfg.intraday_enabled or not isinstance(doc, dict):
        return {}
    ts = _num(doc.get("ts_ms"))
    if ts is None or ts <= 0 or (cfg.intraday_max_age_sec > 0 and now_ms - ts > cfg.intraday_max_age_sec * 1000):
        return {}
    matrix = doc.get("matrix") if isinstance(doc.get("matrix"), dict) else {}
    samples = doc.get("samples") if isinstance(doc.get("samples"), dict) else {}
    floor_n = _num(doc.get("min_overlap"))
    out: Dict[Tuple[str, str], float] = {}
    for a, row in matrix.items():
        if not isinstance(row, dict):
            continue
        for b, v in row.items():
            rho = _num(v)
            A, B = str(a).upper(), str(b).upper()
            if rho is None or A == B:
                continue
            n = _num((samples.get(a) or {}).get(b)) if isinstance(samples.get(a), dict) else None
            if n is None:
                n = floor_n
            if n is None or n < cfg.intraday_min_samples:
                continue
            out[(A, B) if A < B else (B, A)] = max(-1.0, min(1.0, rho))
    return out


class CorrelationModel:
    """rho lookup: daily return correlation, else fresh intraday (1-minute) correlation, else the
    sector proxy, else None."""

    def __init__(self, returns: Optional[Mapping[str, Mapping[int, float]]] = None,
                 sectors: Optional[Mapping[str, str]] = None, cfg: CorrelationConfig = CorrelationConfig(),
                 intraday: Optional[Mapping[Tuple[str, str], float]] = None):
        self.returns = {k.upper(): v for k, v in (returns or {}).items()}
        self.sectors = {k.upper(): v for k, v in (sectors or {}).items()}
        self.cfg = cfg
        self.intraday = dict(intraday or {})        # intraday_pairs(...) output, already filtered
        self._cache: Dict[Tuple[str, str], Tuple[Optional[float], str]] = {}

    def rho(self, a: str, b: str) -> Tuple[Optional[float], str]:
        """(rho, source) with source in self / returns (daily) / intraday / sector / unknown."""
        a, b = a.upper(), b.upper()
        if a == b:
            return 1.0, "self"
        key = (a, b) if a < b else (b, a)
        if key in self._cache:
            return self._cache[key]
        val: Tuple[Optional[float], str] = (None, "unknown")
        ra, rb = self.returns.get(a), self.returns.get(b)
        if ra and rb:
            r = return_correlation(ra, rb, self.cfg.lookback, self.cfg.min_overlap)
            if r is not None:
                val = (r, "returns")
        sa, sb = self.sectors.get(a), self.sectors.get(b)
        same_sector = bool(sa and sb and sa == sb)
        if val[0] is None and key in self.intraday:
            rho = round(self.intraday[key], 4)
            # 1-minute returns understate co-movement over a holding period: never below the sector proxy
            if same_sector and rho < self.cfg.sector_default:
                val = (self.cfg.sector_default, "sector")
            else:
                val = (rho, "intraday")
        if val[0] is None and same_sector:
            val = (self.cfg.sector_default, "sector")
        self._cache[key] = val
        return val


def direction(side: str) -> int:
    s = (side or "").strip().upper()
    if s in ("CE", "CALL", "BUY CALL", "LONG"):
        return 1
    if s in ("PE", "PUT", "BUY PUT", "SHORT"):
        return -1
    return 0


@dataclass(frozen=True)
class OpenExposure:
    symbol: str
    side: str
    capital: float          # premium deployed (or reserved for a pending order)


@dataclass(frozen=True)
class CorrelatedExposure:
    exposure: float                         # rho-weighted premium aligned with the new trade
    contributors: List[Dict[str, object]]   # [{symbol, side, rho, source, aligned, capital}]
    unknown: List[str]                      # open symbols with no correlation estimate
    sources: Dict[str, str] = field(default_factory=dict)   # open symbol -> source used for the pair


def correlated_exposure(
    symbol: str, side: str, positions: Iterable[OpenExposure], model: CorrelationModel,
) -> CorrelatedExposure:
    d_new = direction(side)
    total = 0.0
    contrib: List[Dict[str, object]] = []
    unknown: List[str] = []
    sources: Dict[str, str] = {}
    for p in positions:
        if p.capital <= 0:
            continue
        rho, src = model.rho(symbol, p.symbol)
        sources[p.symbol.upper()] = src
        if rho is None:
            unknown.append(p.symbol.upper())
            continue
        d_open = direction(p.side)
        aligned = rho * d_new * d_open if d_new and d_open else abs(rho)
        if aligned < model.cfg.threshold:
            continue
        total += aligned * p.capital
        contrib.append({"symbol": p.symbol.upper(), "side": p.side, "rho": rho, "source": src,
                        "aligned": round(aligned, 4), "capital": round(p.capital, 2)})
    return CorrelatedExposure(round(total, 2), contrib, sorted(set(unknown)), sources)


def correlation_room(capital: float, exposure: float, cfg: CorrelationConfig = CorrelationConfig()) -> float:
    """Premium still allowed in trades aligned with the existing correlated book (>= 0)."""
    return round(max(max(capital, 0.0) * cfg.max_correlated_pct / 100.0 - max(exposure, 0.0), 0.0), 2)
