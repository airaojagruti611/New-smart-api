"""
app/momentum_scan.py
────────────────────
Momentum shortlist: which F&O stocks are worth trading RIGHT NOW, and on
which side (CE / PE). Replaces the "has it moved?" test of scan_step1_step2.py
(day high/low >= 2% vs prev close, option high/open >= 30%) with "is it still
moving, and is the option following?".

Per stock (direction = sign of % change vs previous close):

  Hard filters (all must pass -> eligible)
    in F&O universe, not in the NSE ban list
    |chg %| >= min_move_pct
    range position in the trade direction >= min_range_pos
        UP   : (ltp - low) / (high - low)      near 1 = holding the highs
        DOWN : (high - ltp) / (high - low)     near 1 = holding the lows
    ATM option on the trade side found among TODAY's, FRESH, NON-EXPIRED ticks
        (expiry >= today, and = md:active_expiry[underlying] when published)
    that option's premium is up vs its previous close / open
    option ltp / option day high >= min_opt_near_high (move not already faded)
    option bid/ask spread % <= max_spread_pct (when quoted)

  Score 0..100
    20  move strength      |chg %| / full_move_pct (capped)
    20  range position     in the trade direction
    10  5-min ROC          in the trade direction, / roc5_full_pct
    10  15-min ROC         in the trade direction, / roc15_full_pct
    10  relative volume    today's cum. volume vs same-time average (addons), 2x = full
    10  trend alignment    Supertrend + EMA9/26 (md:momentum:confirm) agree with direction
    10  option confirms    trade-side premium up AND opposite-side premium down
                           (both up = volatility expansion, not direction -> 0, flagged)
    10  option near high   (ltp/high - 0.7) / 0.3

Missing optional inputs (ROC history, relative volume, trend) score 0: the
scan is conservative, never optimistic.

The shortlist = top_n eligible stocks by score. ICARE's momentum gate
(run_icare.py, MOMENTUM_GATE_MODE) rejects entries outside it.

No I/O here — Redis wiring lives in run_momentum_scan.py.
"""

from __future__ import annotations

import datetime as dt
import os
from dataclasses import asdict, dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence, Tuple


@dataclass(frozen=True)
class MomentumConfig:
    top_n: int = 12
    min_move_pct: float = 1.0
    full_move_pct: float = 3.0
    min_range_pos: float = 0.6
    min_opt_near_high: float = 0.80
    max_spread_pct: float = 5.0
    max_tick_age_ms: int = 120_000
    roc5_full_pct: float = 0.5
    roc15_full_pct: float = 1.0
    min_score: float = 0.0

    @classmethod
    def from_env(cls) -> "MomentumConfig":
        g = os.getenv
        return cls(
            top_n=int(g("MOMENTUM_TOP_N", "12")),
            min_move_pct=float(g("MOMENTUM_MIN_MOVE_PCT", "1.0")),
            full_move_pct=float(g("MOMENTUM_FULL_MOVE_PCT", "3.0")),
            min_range_pos=float(g("MOMENTUM_MIN_RANGE_POS", "0.6")),
            min_opt_near_high=float(g("MOMENTUM_MIN_OPT_NEAR_HIGH", "0.80")),
            max_spread_pct=float(g("MOMENTUM_MAX_SPREAD_PCT", "5.0")),
            max_tick_age_ms=int(float(g("MOMENTUM_MAX_TICK_AGE_SEC", "120")) * 1000),
            roc5_full_pct=float(g("MOMENTUM_ROC5_FULL_PCT", "0.5")),
            roc15_full_pct=float(g("MOMENTUM_ROC15_FULL_PCT", "1.0")),
            min_score=float(g("MOMENTUM_MIN_SCORE", "0")),
        )


@dataclass(frozen=True)
class StockSnap:
    symbol: str
    ltp: float
    prev_close: float
    high: float
    low: float
    ts_ms: int


@dataclass(frozen=True)
class OptSnap:
    tradingsymbol: str
    underlying: str
    expiry: str          # ISO date
    strike: float
    cp: str              # CE / PE
    ltp: float
    open: Optional[float]
    high: Optional[float]
    prev_close: Optional[float]
    bid: Optional[float]
    ask: Optional[float]
    ts_ms: int


@dataclass
class MomentumResult:
    symbol: str
    eligible: bool
    score: float
    direction: str                       # UP / DOWN / FLAT
    side: str                            # CE / PE / ""
    chg_pct: Optional[float] = None
    range_pos: Optional[float] = None    # in the trade direction, 0..1
    roc5_pct: Optional[float] = None
    roc15_pct: Optional[float] = None
    rvol: Optional[float] = None
    trend_signal: str = ""
    option: str = ""                     # chosen ATM tradingsymbol
    option_expiry: str = ""
    option_strike: Optional[float] = None
    option_chg_pct: Optional[float] = None
    opposite_chg_pct: Optional[float] = None
    option_near_high: Optional[float] = None
    option_spread_pct: Optional[float] = None
    leverage: Optional[float] = None     # option % move / |stock % move|
    components: Dict[str, float] = field(default_factory=dict)
    reasons: List[str] = field(default_factory=list)   # why not eligible
    flags: List[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


# ── helpers ────────────────────────────────────────────────────────────────

def _pct(a: Optional[float], b: Optional[float]) -> Optional[float]:
    if a is None or b is None or b <= 0:
        return None
    return (a / b - 1.0) * 100.0


def _clip01(x: float) -> float:
    return max(0.0, min(1.0, x))


def parse_iso_date(s) -> Optional[dt.date]:
    try:
        return dt.date.fromisoformat(str(s or "")[:10])
    except ValueError:
        return None


def option_live(opt: OptSnap, today: dt.date, active_expiry: Optional[str]) -> bool:
    """Same rule as the ScripMaster filter: never an expired contract; the producer's active expiry when known."""
    exp = parse_iso_date(opt.expiry)
    if exp is None or exp < today:
        return False
    if active_expiry and opt.expiry[:10] != active_expiry[:10]:
        return False
    return True


def roc_pct(history: Sequence[Tuple[int, float]], now_ms: int, minutes: int, ltp: float) -> Optional[float]:
    """% change of ltp vs the last price at or before now - minutes. history = [(ts_ms, price)] ascending."""
    cutoff = now_ms - minutes * 60_000
    ref = None
    for ts, px in history:
        if ts <= cutoff:
            ref = px
        else:
            break
    return _pct(ltp, ref)


def spread_pct(bid: Optional[float], ask: Optional[float]) -> Optional[float]:
    if not bid or not ask or bid <= 0 or ask < bid:
        return None
    mid = (bid + ask) / 2.0
    return (ask - bid) / mid * 100.0


def option_chg_pct(o: OptSnap) -> Optional[float]:
    base = o.prev_close if o.prev_close and o.prev_close > 0 else o.open
    return _pct(o.ltp, base)


def pick_atm(options: Iterable[OptSnap], spot: float, cp: str) -> Optional[OptSnap]:
    cands = [o for o in options if o.cp == cp and o.ltp > 0]
    if not cands:
        return None
    return min(cands, key=lambda o: (abs(o.strike - spot), o.strike))


# ── evaluation ─────────────────────────────────────────────────────────────

def evaluate_stock(
    stock: Optional[StockSnap],
    options: Sequence[OptSnap],
    now_ms: int,
    today: dt.date,
    cfg: MomentumConfig,
    *,
    symbol: str = "",
    active_expiry: Optional[str] = None,
    in_universe: bool = True,
    banned: bool = False,
    history: Sequence[Tuple[int, float]] = (),
    rvol: Optional[float] = None,
    trend_signal: str = "",
) -> MomentumResult:
    sym = (stock.symbol if stock else symbol).upper()
    res = MomentumResult(symbol=sym, eligible=False, score=0.0, direction="FLAT", side="")
    rs = res.reasons

    if not in_universe:
        rs.append("not_in_fo_universe")
    if banned:
        rs.append("fo_ban_period")
    if stock is None:
        rs.append("no_tick_today")
        return res
    if now_ms - stock.ts_ms > cfg.max_tick_age_ms:
        rs.append("stale_tick")
        return res

    chg = _pct(stock.ltp, stock.prev_close)
    if chg is None:
        rs.append("no_prev_close")
        return res
    res.chg_pct = chg
    up = chg > 0
    res.direction = "UP" if chg > 0 else "DOWN" if chg < 0 else "FLAT"
    res.side = "CE" if up else "PE" if chg < 0 else ""
    sign = 1.0 if up else -1.0
    if abs(chg) < cfg.min_move_pct:
        rs.append("move_below_min")

    rng = stock.high - stock.low
    if rng > 0:
        pos = (stock.ltp - stock.low) / rng if up else (stock.high - stock.ltp) / rng
        res.range_pos = _clip01(pos)
        if res.range_pos < cfg.min_range_pos:
            rs.append("faded_from_extreme")
    else:
        res.range_pos = None
        rs.append("no_day_range")

    res.roc5_pct = roc_pct(history, now_ms, 5, stock.ltp)
    res.roc15_pct = roc_pct(history, now_ms, 15, stock.ltp)
    res.rvol = rvol
    res.trend_signal = trend_signal or ""

    comp = res.components
    comp["move"] = 20.0 * _clip01(abs(chg) / cfg.full_move_pct)
    comp["range"] = 20.0 * (res.range_pos or 0.0)
    comp["roc5"] = 10.0 * _clip01(sign * res.roc5_pct / cfg.roc5_full_pct) if res.roc5_pct is not None else 0.0
    comp["roc15"] = 10.0 * _clip01(sign * res.roc15_pct / cfg.roc15_full_pct) if res.roc15_pct is not None else 0.0
    comp["rvol"] = 10.0 * _clip01((rvol - 1.0) / 1.0) if rvol is not None else 0.0
    want = "BUY CALL" if up else "BUY PUT"
    comp["trend"] = 10.0 if (trend_signal or "").upper() == want else 0.0
    for name, val in (("roc5", res.roc5_pct), ("rvol", rvol), ("trend", trend_signal or None)):
        if val is None:
            res.flags.append(f"{name}_unavailable")

    # option side: today's, fresh, non-expired contracts only
    live = [o for o in options
            if option_live(o, today, active_expiry) and now_ms - o.ts_ms <= cfg.max_tick_age_ms]
    if len(live) < len(options):
        res.flags.append(f"options_dropped={len(options) - len(live)}")
    opt = pick_atm(live, stock.ltp, res.side) if res.side else None
    comp["opt_confirm"] = comp["opt_high"] = 0.0
    if opt is None:
        rs.append("no_live_atm_option")
    else:
        res.option, res.option_expiry, res.option_strike = opt.tradingsymbol, opt.expiry, opt.strike
        oc = option_chg_pct(opt)
        res.option_chg_pct = oc
        opp = next((o for o in live if o.cp != opt.cp and o.strike == opt.strike), None)
        res.opposite_chg_pct = option_chg_pct(opp) if opp else None
        if oc is None or oc <= 0:
            rs.append("option_not_expanding")
        else:
            res.leverage = oc / abs(chg) if chg else None
            if res.opposite_chg_pct is not None and res.opposite_chg_pct > 0:
                res.flags.append("both_sides_up_iv_expansion")
            else:
                comp["opt_confirm"] = 10.0
        if opt.high and opt.high > 0:
            res.option_near_high = opt.ltp / opt.high
            comp["opt_high"] = 10.0 * _clip01((res.option_near_high - 0.7) / 0.3)
            if res.option_near_high < cfg.min_opt_near_high:
                rs.append("option_faded_from_high")
        else:
            rs.append("option_no_high")
        res.option_spread_pct = spread_pct(opt.bid, opt.ask)
        if res.option_spread_pct is not None and res.option_spread_pct > cfg.max_spread_pct:
            rs.append("option_spread_wide")

    res.score = round(sum(comp.values()), 2)
    if res.score < cfg.min_score:
        rs.append("score_below_min")
    res.eligible = not rs
    return res


def rank_shortlist(results: Iterable[MomentumResult], top_n: int) -> List[MomentumResult]:
    ok = [r for r in results if r.eligible]
    ok.sort(key=lambda r: (-r.score, r.symbol))
    return ok[:max(0, top_n)]


def shortlist_doc(results: List[MomentumResult], now_ms: int, today: dt.date, cfg: MomentumConfig) -> dict:
    top = rank_shortlist(results, cfg.top_n)
    reject_counts: Dict[str, int] = {}
    for r in results:
        for code in r.reasons:
            reject_counts[code] = reject_counts.get(code, 0) + 1
    keep = ("symbol", "side", "direction", "score", "chg_pct", "range_pos", "roc5_pct", "roc15_pct", "rvol",
            "trend_signal", "option", "option_expiry", "option_chg_pct", "option_near_high", "leverage")
    return {
        "ts_ms": now_ms,
        "date": today.isoformat(),
        "top_n": cfg.top_n,
        "scanned": len(results),
        "eligible": sum(1 for r in results if r.eligible),
        "count": len(top),
        "symbols": [{k: getattr(r, k) for k in keep} for r in top],
        "reject_counts": dict(sorted(reject_counts.items(), key=lambda kv: -kv[1])),
    }


# ── ICARE gate ─────────────────────────────────────────────────────────────

def gate_reasons(doc: Optional[dict], symbol: str, side: str, now_ms: int, today: dt.date,
                 max_age_ms: int) -> List[str]:
    """[] = allowed. A missing / stale / other-day shortlist fails closed."""
    if not isinstance(doc, dict):
        return ["momentum_shortlist_unavailable"]
    try:
        age = now_ms - int(doc.get("ts_ms") or 0)
    except (TypeError, ValueError):
        age = max_age_ms + 1
    if age > max_age_ms or str(doc.get("date") or "") != today.isoformat():
        return ["momentum_shortlist_stale"]
    sym, sd = symbol.upper(), side.upper()
    for row in doc.get("symbols") or []:
        if str(row.get("symbol") or "").upper() == sym:
            return [] if str(row.get("side") or "").upper() == sd else ["momentum_side_mismatch"]
    return ["momentum_not_shortlisted"]
