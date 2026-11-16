"""
app/correlation.py
───────────────────────
Correlation input for ICARE (REMAINING_WORK C "Correlation engine"; this
module only EXPOSES the value — app/icare.py is not changed here).

  1. Per-symbol 1m log returns from closed candles, aligned on bar ts_ms.
  2. Pearson correlation of every pair with >= MIN_OVERLAP common bars.
  3. Exposure correlation of a NEW trade vs the open book, side-aware:
       long CE on A vs open long CE on B  -> +corr(A, B)   (same bet)
       long CE on A vs open long PE on B  -> -corr(A, B)   (offsetting)
     max_corr_ce / max_corr_pe = the highest such value over open
     positions (same underlying = 1.0 / -1.0), with the symbol it comes from.

No I/O here — run_correlation.py publishes md:correlation:latest:{SYM}.
"""

from __future__ import annotations

import math
import os
from dataclasses import asdict, dataclass
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from .candle_types import Candle

MIN_OVERLAP = int(os.getenv("CORR_MIN_OVERLAP", "30"))


def log_returns(candles: Sequence[Candle]) -> Dict[int, float]:
    """ts_ms of the later bar -> ln(close / previous close). Bars must be oldest-first."""
    out: Dict[int, float] = {}
    prev: Optional[Candle] = None
    for c in candles:
        if prev is not None and prev.c > 0 and c.c > 0:
            out[int(c.ts_ms)] = math.log(c.c / prev.c)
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


def pair_correlation(a: Mapping[int, float], b: Mapping[int, float], min_overlap: int = MIN_OVERLAP) -> Optional[float]:
    common = sorted(set(a) & set(b))
    if len(common) < min_overlap:
        return None
    return pearson([a[t] for t in common], [b[t] for t in common])


def correlation_matrix(
    candles_by_sym: Mapping[str, Sequence[Candle]], min_overlap: int = MIN_OVERLAP
) -> Dict[str, Dict[str, float]]:
    return correlation_matrix_with_samples(candles_by_sym, min_overlap)[0]


def correlation_matrix_with_samples(
    candles_by_sym: Mapping[str, Sequence[Candle]], min_overlap: int = MIN_OVERLAP
) -> Tuple[Dict[str, Dict[str, float]], Dict[str, Dict[str, int]]]:
    """(matrix, samples): samples[a][b] = common bars behind matrix[a][b] (ICARE checks it)."""
    rets = {s.upper(): log_returns(cs) for s, cs in candles_by_sym.items()}
    syms = sorted(rets)
    out: Dict[str, Dict[str, float]] = {s: {} for s in syms}
    n_out: Dict[str, Dict[str, int]] = {s: {} for s in syms}
    for i, a in enumerate(syms):
        for b in syms[i + 1:]:
            c = pair_correlation(rets[a], rets[b], min_overlap)
            if c is None:
                continue
            c = round(c, 4)
            n = len(set(rets[a]) & set(rets[b]))
            out[a][b] = out[b][a] = c
            n_out[a][b] = n_out[b][a] = n
    return out, n_out


def position_option_side(doc: Mapping) -> str:
    """CE / PE of an open-position doc ('side', 'direction', or the option symbol suffix)."""
    side = str(doc.get("side") or "").strip().upper()
    if side in ("CE", "PE"):
        return side
    direction = str(doc.get("direction") or "").strip().upper()
    if direction in ("CALL", "BUY CALL"):
        return "CE"
    if direction in ("PUT", "BUY PUT"):
        return "PE"
    for k in ("tradingsymbol", "option_symbol", "option"):
        ts = str(doc.get(k) or "").strip().upper()
        if ts.endswith("CE"):
            return "CE"
        if ts.endswith("PE"):
            return "PE"
    return ""


@dataclass(frozen=True)
class ExposureCorrelation:
    symbol: str
    n_open: int
    max_corr_ce: Optional[float]
    with_ce: str
    max_corr_pe: Optional[float]
    with_pe: str
    unknown: List[str]          # open symbols without enough overlapping bars

    def to_dict(self) -> dict:
        return asdict(self)


def exposure_correlation(
    symbol: str, open_book: Iterable[Tuple[str, str]], matrix: Mapping[str, Mapping[str, float]]
) -> ExposureCorrelation:
    sym = symbol.upper()
    best: Dict[str, Tuple[Optional[float], str]] = {"CE": (None, ""), "PE": (None, "")}
    unknown: List[str] = []
    book = [(s.upper(), (side or "").upper()) for s, side in open_book]
    for other, oside in book:
        if oside not in ("CE", "PE"):
            continue
        corr = 1.0 if other == sym else (matrix.get(sym) or {}).get(other)
        if corr is None:
            unknown.append(other)
            continue
        for cand_side in ("CE", "PE"):
            eff = corr if cand_side == oside else -corr
            cur, _ = best[cand_side]
            if cur is None or eff > cur:
                best[cand_side] = (round(eff, 4), other)
    return ExposureCorrelation(
        symbol=sym, n_open=len(book),
        max_corr_ce=best["CE"][0], with_ce=best["CE"][1],
        max_corr_pe=best["PE"][0], with_pe=best["PE"][1],
        unknown=sorted(set(unknown)),
    )
