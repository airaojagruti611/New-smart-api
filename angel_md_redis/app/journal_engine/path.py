"""
Premium path + market snapshots (spec Module 20 §2 "record the premium path", §6).

A snapshot is what was KNOWN at its timestamp: build_snapshot() only reads the latest
docs as they are at that moment and stamps the quote age; nothing is ever written back
into an earlier snapshot (the SQLite table is append-only, see database.py).

The premium path used for excursions and counterfactual replay is the BID series
(what a long option could be sold for), the same basis the journal marks on.
Stale points (quote older than the age limit) are kept for audit but flagged and
skipped by the replay.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional

IN_TRADE = "IN_TRADE"
POST_EXIT = "POST_EXIT"
ENTRY = "ENTRY"
EXIT = "EXIT"

STRONG_TRENDS = ("STRONG", "EXPLOSIVE")


def _f(v) -> Optional[float]:
    try:
        if v is None or v == "":
            return None
        x = float(v)
        return x if x == x else None
    except (TypeError, ValueError):
        return None


@dataclass(frozen=True)
class PathPoint:
    ts_ms: int
    bid: Optional[float]
    ask: Optional[float] = None
    ltp: Optional[float] = None
    strong: Optional[bool] = None      # trend still strong at this point (runner layer); None = unknown
    phase: str = IN_TRADE
    stale: bool = False


def points_from_rows(rows: Iterable[dict]) -> List[PathPoint]:
    """Snapshot rows (dicts, e.g. from SQLite) -> PathPoints sorted by time."""
    out = []
    for r in rows:
        strong = r.get("trend_strong")
        out.append(PathPoint(
            ts_ms=int(r.get("ts_ms") or 0), bid=_f(r.get("bid")), ask=_f(r.get("ask")), ltp=_f(r.get("ltp")),
            strong=None if strong is None or strong == "" else bool(int(strong)),
            phase=str(r.get("phase") or IN_TRADE), stale=bool(int(r.get("stale") or 0)),
        ))
    return sorted(out, key=lambda p: p.ts_ms)


def usable(points: Iterable[PathPoint]) -> List[PathPoint]:
    return [p for p in points if p.bid is not None and p.bid > 0 and not p.stale]


def excursions(points: Iterable[PathPoint], entry_px: float, entry_ts_ms: int,
               until_ts_ms: Optional[int] = None) -> dict:
    """
    Highest / lowest premium since entry WITH timestamps, MFE / MAE in % of entry.
    The entry itself counts as the first observation, so MFE / MAE are >= 0 / <= 0.
    """
    hi, hi_ts, lo, lo_ts = entry_px, entry_ts_ms, entry_px, entry_ts_ms
    n = 0
    for p in usable(points):
        if p.ts_ms < entry_ts_ms or (until_ts_ms is not None and p.ts_ms > until_ts_ms):
            continue
        n += 1
        if p.bid > hi:
            hi, hi_ts = p.bid, p.ts_ms
        if p.bid < lo:
            lo, lo_ts = p.bid, p.ts_ms
    return {
        "max_premium": round(hi, 4), "max_premium_ts_ms": hi_ts,
        "min_premium": round(lo, 4), "min_premium_ts_ms": lo_ts,
        "mfe_pct": round((hi / entry_px - 1.0) * 100.0, 4) if entry_px else None,
        "mae_pct": round((lo / entry_px - 1.0) * 100.0, 4) if entry_px else None,
        "time_to_mfe_sec": round((hi_ts - entry_ts_ms) / 1000.0, 3),
        "time_to_mae_sec": round((lo_ts - entry_ts_ms) / 1000.0, 3),
        "path_points": n,
    }


def merge_journal_marks(exc: dict, rec: dict, entry_px: float, entry_ts_ms: int) -> dict:
    """
    The journal marks every JOURNAL_MARK_SEC and may catch a high / low between our
    snapshots: take the more extreme of both, with that source's timestamp.
    """
    out = dict(exc)
    jmax, jmin = _f(rec.get("max_premium")), _f(rec.get("min_premium"))
    if jmax is not None and jmax > out["max_premium"]:
        out["max_premium"] = round(jmax, 4)
        out["max_premium_ts_ms"] = int(_f(rec.get("max_premium_ts_ms")) or 0) or out["max_premium_ts_ms"]
    if jmin is not None and 0 < jmin < out["min_premium"]:
        out["min_premium"] = round(jmin, 4)
        out["min_premium_ts_ms"] = int(_f(rec.get("min_premium_ts_ms")) or 0) or out["min_premium_ts_ms"]
    if entry_px:
        out["mfe_pct"] = round((out["max_premium"] / entry_px - 1.0) * 100.0, 4)
        out["mae_pct"] = round((out["min_premium"] / entry_px - 1.0) * 100.0, 4)
    out["time_to_mfe_sec"] = round((out["max_premium_ts_ms"] - entry_ts_ms) / 1000.0, 3)
    out["time_to_mae_sec"] = round((out["min_premium_ts_ms"] - entry_ts_ms) / 1000.0, 3)
    return out


def post_exit_analysis(points: Iterable[PathPoint], exit_px: float, exit_ts_ms: int, entry_px: float) -> dict:
    """What the premium did AFTER the actual exit (observation window). available=0 = no data."""
    after = [p for p in usable(points) if p.ts_ms > exit_ts_ms]
    if not after or not exit_px:
        return {"post_exit_available": 0, "post_exit_points": 0}
    top = max(after, key=lambda p: p.bid)
    low = min(after, key=lambda p: p.bid)
    return {
        "post_exit_available": 1,
        "post_exit_points": len(after),
        "post_exit_observed_sec": round((after[-1].ts_ms - exit_ts_ms) / 1000.0, 3),
        "post_exit_max": top.bid, "post_exit_max_ts_ms": top.ts_ms,
        "post_exit_min": low.bid, "post_exit_min_ts_ms": low.ts_ms,
        "post_exit_last": after[-1].bid,
        # upside left on the table, % of the EXIT price and of the ENTRY premium
        "missed_upside_pct": round(max(top.bid / exit_px - 1.0, 0.0) * 100.0, 4),
        "missed_upside_entry_pct": round(max(top.bid - exit_px, 0.0) / entry_px * 100.0, 4) if entry_px else None,
        "avoided_drawdown_pct": round(max(1.0 - low.bid / exit_px, 0.0) * 100.0, 4),
    }


# ── Snapshot from the latest Redis docs ────────────────────────────────

SNAPSHOT_COLUMNS = (
    "bid", "ask", "ltp", "mid", "spread_pct", "depth", "bid_qty", "ask_qty", "bid_depth5", "ask_depth5",
    "liquidity_score", "quote_ts_ms", "quote_age_ms", "stale", "spot",
    "delta", "gamma", "theta", "vega", "iv", "iv_change_pct", "greeks_phase",
    "oi", "oi_change", "oi_change_pct", "oi_buildup", "und_oi_buildup",
    "em_pct", "em_direction", "direction_score", "st_bias", "ema9", "ema26",
    "imbalance", "regime", "tsl_stop", "tsl_pct", "trend_strength", "trend_strong",
)


def _first(d: dict, *keys):
    for k in keys:
        v = d.get(k)
        if v not in (None, ""):
            return v
    return None


def build_snapshot(now_ms: int, phase: str, docs: Dict[str, dict], max_quote_age_ms: int) -> dict:
    """
    One market snapshot from the latest docs at `now_ms`:
      bidask (contract), eq (underlying quote), greeks, oi (contract), oi_und, em, st, ema,
      liq, imb, regime, tsl (md:tsl:latest) — any may be {}.
    Values are copied as they are NOW; the quote age is stamped so later analysis knows
    how fresh the evidence was. Unknown docs leave None, never a guess.
    """
    g = lambda name: docs.get(name) or {}                                   # noqa: E731
    ba, eq, gk, oi, oiu = g("bidask"), g("eq"), g("greeks"), g("oi"), g("oi_und")
    em, st, ema, liq, imb, reg, tsl = g("em"), g("st"), g("ema"), g("liq"), g("imb"), g("regime"), g("tsl")
    qts = _f(_first(ba, "recv_ts_ms", "ts_ms"))
    age = None if qts is None else max(int(now_ms - qts), 0)
    stale = 1 if (age is None or age > max_quote_age_ms) else 0
    em_pct = _f(em.get("expected_move_pct"))
    trend = str(tsl.get("trend_strength") or "") or None
    row = {
        "ts_ms": int(now_ms),
        "phase": phase,
        "bid": _f(ba.get("bid")), "ask": _f(ba.get("ask")), "ltp": _f(ba.get("ltp")), "mid": _f(ba.get("mid")),
        "spread_pct": _f(ba.get("spread_pct")), "depth": _f(ba.get("depth")),
        "bid_qty": _f(ba.get("bid_qty")), "ask_qty": _f(ba.get("ask_qty")),
        "bid_depth5": str(ba.get("bid_depth5") or "") or None, "ask_depth5": str(ba.get("ask_depth5") or "") or None,
        "liquidity_score": _f(_first(liq, "liquidity_score") or ba.get("liquidity_score")),
        "quote_ts_ms": None if qts is None else int(qts), "quote_age_ms": age, "stale": stale,
        "spot": _f(_first(eq, "mid", "ltp")),
        "delta": _f(gk.get("delta")), "gamma": _f(gk.get("gamma")), "theta": _f(gk.get("theta")),
        "vega": _f(gk.get("vega")), "iv": _f(gk.get("iv")), "iv_change_pct": _f(gk.get("iv_pct")),
        "greeks_phase": str(gk.get("phase") or "") or None,
        "oi": _f(oi.get("oi")), "oi_change": _f(oi.get("oi_change")), "oi_change_pct": _f(oi.get("oi_change_pct")),
        "oi_buildup": str(oi.get("buildup_type") or "") or None,
        "und_oi_buildup": str(oiu.get("dominant_buildup") or "") or None,
        "em_pct": None if em_pct is None else round(em_pct * 100.0, 4),
        "em_direction": str(em.get("direction") or "") or None,
        "direction_score": _f(em.get("direction_score")),
        "st_bias": str(st.get("bias") or "") or None,
        "ema9": _f(ema.get("ema9")), "ema26": _f(ema.get("ema26")),
        "imbalance": str(imb.get("signal") or "") or None,
        "regime": str(reg.get("regime") or "") or None,
        "tsl_stop": _f(tsl.get("current_trailing_stop")), "tsl_pct": _f(tsl.get("trailing_percentage")),
        "trend_strength": trend,
        "trend_strong": None if trend is None else (1 if trend.upper() in STRONG_TRENDS else 0),
    }
    return row


def snapshot_extra(docs: Dict[str, dict]) -> str:
    """Compact JSON of the raw docs (audit; lets later analysis read fields we did not map)."""
    keep = {k: v for k, v in docs.items() if v}
    return json.dumps(keep, separators=(",", ":"), default=str)
