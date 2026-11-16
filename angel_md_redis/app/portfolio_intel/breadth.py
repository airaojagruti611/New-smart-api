"""
Market Breadth Engine (spec "Portfolio Exposure Monitor" §3). Pure, no I/O.

  A = advancing, D = declining, U = unchanged, N = A + D + U   (fresh stocks only)
  Advance/Decline ratio = A / D            (None = unavailable when D == 0)
  Breadth %             = (A - D) / (A + D) x 100   (None when A + D == 0)

Only observations with a valid ltp, a valid previous close AND a timestamp no
older than `fresh_max_age_sec` are counted. Missing or stale stocks are NOT
unchanged: they are reported under coverage (`stale`, `missing`) and lower the
breadth confidence.

Also: short-term breadth (rising / falling over 1, 5, 15 minutes), momentum
breadth (last 5 min change vs the 5 min before), volume breadth (total buy vs
sell quantity), sector breadth (% advancing per sector), F&O signal breadth
(bullish / bearish / neutral candidates) and breadth divergence (index vs
participation).
"""

from __future__ import annotations

import math
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from app.portfolio_intel.config import IntelConfig

PricePoint = Tuple[int, float]          # (ts_ms, price)


def _f(v) -> Optional[float]:
    try:
        if v is None or v == "":
            return None
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def adv_dec(advancing: int, declining: int, unchanged: int = 0) -> Dict[str, object]:
    """Core A/D figures. Ratios are None (unavailable) instead of dividing by zero."""
    a, d, u = int(advancing), int(declining), int(unchanged)
    n = a + d + u
    return {
        "advancing": a,
        "declining": d,
        "unchanged": u,
        "total": n,
        "ad_ratio": round(a / d, 4) if d > 0 else None,
        "breadth_pct": round((a - d) / (a + d) * 100.0, 4) if (a + d) > 0 else None,
        "advancing_pct": round(a / n * 100.0, 2) if n else None,
        "declining_pct": round(d / n * 100.0, 2) if n else None,
        "unchanged_pct": round(u / n * 100.0, 2) if n else None,
    }


def classify_change(chg_pct: Optional[float], eps_pct: float = 0.0) -> Optional[str]:
    """'A' / 'D' / 'U' from a % change, None when the change is unknown."""
    if chg_pct is None:
        return None
    if chg_pct > eps_pct:
        return "A"
    if chg_pct < -eps_pct:
        return "D"
    return "U"


def observation(doc: Optional[Mapping], now_ms: int, cfg: IntelConfig) -> Dict[str, object]:
    """
    One stock's latest eq observation -> {status: FRESH/STALE/INVALID, chg_pct, ts_ms, ltp, tbq, tsq}.
    `doc` carries ltp, c (previous close) and ts_recv / ts_ms.
    """
    if not doc:
        return {"status": "MISSING"}
    ltp, prev = _f(doc.get("ltp")), _f(doc.get("c"))
    ts = _f(doc.get("ts_recv")) or _f(doc.get("ts_ms"))
    if ltp is None or ltp <= 0 or prev is None or prev <= 0:
        return {"status": "INVALID", "ts_ms": ts}
    if ts is None or now_ms - ts > cfg.fresh_max_age_sec * 1000.0:
        return {"status": "STALE", "ts_ms": ts}
    return {"status": "FRESH", "ts_ms": int(ts), "ltp": ltp, "prev_close": prev,
            "chg_pct": (ltp / prev - 1.0) * 100.0, "tbq": _f(doc.get("tbq")), "tsq": _f(doc.get("tsq"))}


def price_at(history: Sequence[PricePoint], at_ms: int) -> Optional[float]:
    """Last price observed at or before `at_ms` (history is oldest-first). None if history starts later."""
    px = None
    for ts, p in history:
        if ts <= at_ms:
            px = p
        else:
            break
    return px


def window_breadth(histories: Mapping[str, Sequence[PricePoint]], fresh: Iterable[str], now_ms: int,
                   minutes: float, eps_pct: float = 0.0) -> Dict[str, object]:
    """Stocks rising / falling over the last `minutes` (fresh stocks with history that old only)."""
    rising = falling = flat = 0
    for sym in fresh:
        h = histories.get(sym) or ()
        if not h:
            continue
        past, cur = price_at(h, now_ms - int(minutes * 60_000)), h[-1][1]
        if past is None or past <= 0:
            continue
        c = classify_change((cur / past - 1.0) * 100.0, eps_pct)
        rising += c == "A"
        falling += c == "D"
        flat += c == "U"
    n = rising + falling + flat
    return {"minutes": minutes, "rising": rising, "falling": falling, "flat": flat, "measured": n,
            "breadth_pct": round((rising - falling) / (rising + falling) * 100.0, 2) if rising + falling else None}


def momentum_breadth(histories: Mapping[str, Sequence[PricePoint]], fresh: Iterable[str], now_ms: int,
                     minutes: float = 5.0) -> Dict[str, object]:
    """Strengthening = |last-window move| larger in the same direction than the window before (accelerating)."""
    strengthening = weakening = 0
    w = int(minutes * 60_000)
    for sym in fresh:
        h = histories.get(sym) or ()
        if not h:
            continue
        p0, p1, p2 = price_at(h, now_ms - 2 * w), price_at(h, now_ms - w), h[-1][1]
        if not p0 or not p1:
            continue
        r_prev, r_last = p1 / p0 - 1.0, p2 / p1 - 1.0
        if r_last == r_prev:
            continue
        # momentum (signed rate of change) rising in the direction of the latest move = strengthening
        if (r_last > r_prev and r_last > 0) or (r_last < r_prev and r_last < 0):
            strengthening += 1
        else:
            weakening += 1
    return {"minutes": minutes, "strengthening": strengthening, "weakening": weakening,
            "measured": strengthening + weakening}


def volume_breadth(obs: Mapping[str, Mapping]) -> Dict[str, object]:
    """Buy/sell imbalance from total buy / sell quantity on the book of each fresh stock."""
    buy_led = sell_led = 0
    tb = ts = 0.0
    for o in obs.values():
        b, s = o.get("tbq"), o.get("tsq")
        if b is None or s is None or b + s <= 0:
            continue
        tb, ts = tb + b, ts + s
        buy_led += b > s
        sell_led += s > b
    return {"buy_led": buy_led, "sell_led": sell_led,
            "imbalance_pct": round((tb - ts) / (tb + ts) * 100.0, 2) if tb + ts > 0 else None}


def sector_breadth(classes: Mapping[str, str], sectors: Mapping[str, str]) -> Dict[str, Dict[str, object]]:
    """Per sector: fresh count, A / D / U and % advancing of the eligible (fresh) stocks."""
    out: Dict[str, Dict[str, int]] = {}
    for sym, c in classes.items():
        b = out.setdefault(sectors.get(sym) or "UNMAPPED", {"n": 0, "A": 0, "D": 0, "U": 0})
        b["n"] += 1
        b[c] += 1
    res: Dict[str, Dict[str, object]] = {}
    for k, b in sorted(out.items()):
        ad = adv_dec(b["A"], b["D"], b["U"])
        res[k] = {"stocks": b["n"], "advancing": b["A"], "declining": b["D"], "unchanged": b["U"],
                  "advancing_pct": ad["advancing_pct"], "breadth_pct": ad["breadth_pct"]}
    return res


def signal_breadth(candidates: Iterable[Mapping]) -> Dict[str, int]:
    """F&O signal breadth: bullish (CE / CALL / BUY CALL), bearish (PE / PUT), neutral (anything else)."""
    out = {"bullish": 0, "bearish": 0, "neutral": 0}
    for c in candidates:
        s = str(c.get("side") or c.get("direction") or c.get("signal") or "").upper()
        if s in ("CE", "CALL", "BUY CALL", "BULLISH", "LONG"):
            out["bullish"] += 1
        elif s in ("PE", "PUT", "BUY PUT", "BEARISH", "SHORT"):
            out["bearish"] += 1
        else:
            out["neutral"] += 1
    return out


def participation(breadth_pct: Optional[float], cfg: IntelConfig) -> str:
    if breadth_pct is None:
        return "UNKNOWN"
    if breadth_pct >= cfg.broad_breadth_pct:
        return "BROAD_ADVANCE"
    if breadth_pct <= -cfg.broad_breadth_pct:
        return "BROAD_DECLINE"
    if abs(breadth_pct) < cfg.weak_breadth_pct:
        return "WEAK"
    return "MIXED"


def detect_divergence(series: Sequence[Tuple[int, Optional[float], Optional[float]]], now_ms: int,
                      cfg: IntelConfig) -> Dict[str, object]:
    """
    `series` oldest-first (ts_ms, index_level, breadth_pct). Over the lookback:
      index up  >= min_index_pct while breadth % falls >= min_breadth_pts  -> BEARISH_DIVERGENCE
      index down <= -min_index_pct while breadth % rises >= min_breadth_pts -> BULLISH_DIVERGENCE
    Static check on the latest point: index up but breadth % < 0 -> NARROW_RALLY, the reverse -> NARROW_DECLINE.
    """
    pts = [p for p in series if p[1] is not None and p[2] is not None and p[1] > 0]
    if len(pts) < 2:
        return {"status": "INSUFFICIENT_HISTORY", "type": None}
    start_ms = now_ms - int(cfg.divergence_lookback_min * 60_000)
    first = next((p for p in pts if p[0] >= start_ms), None)
    last = pts[-1]
    if first is None or first is last:
        return {"status": "INSUFFICIENT_HISTORY", "type": None}
    idx_chg = (last[1] / first[1] - 1.0) * 100.0
    br_chg = last[2] - first[2]
    typ = None
    if idx_chg >= cfg.divergence_min_index_pct and br_chg <= -cfg.divergence_min_breadth_pts:
        typ = "BEARISH_DIVERGENCE"
    elif idx_chg <= -cfg.divergence_min_index_pct and br_chg >= cfg.divergence_min_breadth_pts:
        typ = "BULLISH_DIVERGENCE"
    elif idx_chg >= cfg.divergence_min_index_pct and last[2] < 0:
        typ = "NARROW_RALLY"
    elif idx_chg <= -cfg.divergence_min_index_pct and last[2] > 0:
        typ = "NARROW_DECLINE"
    return {"status": "OK", "type": typ, "index_change_pct": round(idx_chg, 4),
            "breadth_change_pts": round(br_chg, 2), "lookback_min": cfg.divergence_lookback_min}


def equal_weight_index(obs: Mapping[str, Mapping]) -> Optional[float]:
    """Proxy index level (base 100) = 100 x (1 + mean % change) of the fresh stocks."""
    chg = [o["chg_pct"] for o in obs.values() if o.get("chg_pct") is not None]
    return 100.0 * (1.0 + sum(chg) / len(chg) / 100.0) if chg else None


def compute_breadth(
    eq_docs: Mapping[str, Optional[Mapping]],
    universe: Sequence[str],
    sectors: Mapping[str, str],
    now_ms: int,
    cfg: IntelConfig,
    histories: Optional[Mapping[str, Sequence[PricePoint]]] = None,
    candidates: Iterable[Mapping] = (),
    breadth_series: Sequence[Tuple[int, Optional[float], Optional[float]]] = (),
    index_level: Optional[float] = None,
) -> Dict[str, object]:
    """
    `eq_docs` symbol -> latest eq tick fields (ltp, c, ts_recv, tbq, tsq) or None; `universe` the configured
    F&O stocks; `histories` symbol -> [(ts_ms, ltp)] oldest-first; `breadth_series` previous
    (ts_ms, index_level, breadth_pct) points for divergence; `index_level` the real index (None -> equal-weight proxy).
    """
    histories = histories or {}
    universe = [s.upper() for s in universe]
    obs = {s: observation(eq_docs.get(s), now_ms, cfg) for s in universe}
    fresh = {s: o for s, o in obs.items() if o["status"] == "FRESH"}
    classes = {s: classify_change(o["chg_pct"], cfg.unchanged_eps_pct) for s, o in fresh.items()}
    counts = {k: sum(1 for c in classes.values() if c == k) for k in ("A", "D", "U")}
    core = adv_dec(counts["A"], counts["D"], counts["U"])

    n_univ = len(universe)
    coverage_pct = round(len(fresh) / n_univ * 100.0, 2) if n_univ else 0.0
    flags: List[str] = []
    if n_univ == 0:
        flags.append("EMPTY_UNIVERSE")
    if coverage_pct < cfg.min_coverage_pct:
        flags.append("LOW_COVERAGE")
    elif coverage_pct < cfg.good_coverage_pct:
        flags.append("PARTIAL_COVERAGE")
    if core["breadth_pct"] is None:
        flags.append("BREADTH_UNAVAILABLE")
    confidence = round(min(1.0, coverage_pct / cfg.good_coverage_pct) if cfg.good_coverage_pct > 0 else 1.0, 4)

    idx_src = "INDEX" if index_level is not None else "EQUAL_WEIGHT_PROXY"
    idx = index_level if index_level is not None else equal_weight_index(fresh)
    series = list(breadth_series) + [(now_ms, idx, core["breadth_pct"])]
    div = detect_divergence(series, now_ms, cfg)
    if div.get("type"):
        flags.append(div["type"])

    return {
        "ts_ms": now_ms,
        **core,
        "participation": participation(core["breadth_pct"], cfg),
        "coverage": {
            "universe": n_univ,
            "fresh": len(fresh),
            "stale": sum(1 for o in obs.values() if o["status"] == "STALE"),
            "invalid": sum(1 for o in obs.values() if o["status"] == "INVALID"),
            "missing": sum(1 for o in obs.values() if o["status"] == "MISSING"),
            "coverage_pct": coverage_pct,
            "stale_symbols": sorted(s for s, o in obs.items() if o["status"] != "FRESH")[:50],
        },
        "confidence": confidence,
        "short_term": {f"{int(m)}m": window_breadth(histories, fresh, now_ms, m, cfg.unchanged_eps_pct)
                       for m in cfg.short_windows_min},
        "momentum": momentum_breadth(histories, fresh, now_ms),
        "volume": volume_breadth(fresh),
        "sectors": sector_breadth({s: c for s, c in classes.items() if c}, sectors),
        "signals": signal_breadth(candidates),
        "index_level": None if idx is None else round(idx, 4),
        "index_source": idx_src,
        "divergence": div,
        "flags": flags,
    }
