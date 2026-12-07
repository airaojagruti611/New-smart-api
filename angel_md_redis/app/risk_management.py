"""
app/risk_management.py
──────────────────────
Spec §18 Risk Management — the pure sizing rules ICARE (app/icare.py) and the
Capital Allocation Engine (app/capital_alloc.py) share. No I/O.

  §7  Volatility multiplier   M_vol: LOW 0.8 | NORMAL 1.0 | HIGH 0.7 | EXTREME 0-0.4 (0 = block)
      Regime = the MOST SEVERE of the inputs that are known:
        explicit regime label (upstream classifier / message field `vol_regime`)
        India VIX           <12 LOW, <20 NORMAL, <30 HIGH, >=30 EXTREME
        |expected move| % of spot  <0.75 LOW, <2 NORMAL, <4 HIGH, >=4 EXTREME
                            (2 % = strike_select's HIGH_VOL threshold)
      Nothing known -> NORMAL (1.0, flagged VOL_REGIME_UNKNOWN): never a bigger budget.
  §7  Time to expiry / theta  M_time = min(M_dte, M_theta)
        days to expiry  0 (expiry day) 0.5 | 1-2 0.75 | >=3 1.0
        theta burn |theta/day| / premium  >=8 %/day 0.5 | >=4 %/day 0.75 | else 1.0
      "avoid assuming the premium will recover": near expiry the budget only shrinks.
  §7  R_trade = min(R_base x M_vol x M_time, R_remaining, R_portfolio)
  §6  R_lot   = (E - SL) x Q + C_estimated + slippage buffer
        C_estimated = entry + exit charges per lot (one order per leg)
        slippage    = entry half-spread + stop-out slippage % of the stop premium
      L_risk   = floor(R_allowed / R_lot)
      L_budget = floor(A_i / (E x Q + C_entry))
  §5  Low-capital mode: when no whole lot fits, report the minimum capital shortfall
      (cheapest suitable lot cost - money available) instead of forcing a trade.
  §3  Deployable budget (ONE formula, used by ICARE and the Capital Allocation Engine):
        reserve  = total capital x reserve_pct      (share of TOTAL capital: does not shrink as money is used)
        C_deploy = max(0, available - reserve)
        B_new    = min(C_deploy, available x U_max)  (Rs 1,00,000 at 20 % / 80 % -> Rs 80,000;
                   the brief's Rs 64,000 example corresponds to CAPITAL_U_MAX_PCT=64)
  §8  Pending-order reservation: capital / stop risk promised to approvals still being
      executed is taken off the budget so the same funds are never allocated twice.

All multipliers are illustrative starting points from the spec (not calibrated optima);
every threshold has an env override in the runners.
"""

from __future__ import annotations

import datetime as dt
import math
import os
from dataclasses import dataclass
from typing import Dict, Iterable, Optional, Tuple

from app.order_executor.charges import ChargeRates
from app.order_executor.charges import charges as leg_charges
from .utils import env_float

REGIMES = ("LOW", "NORMAL", "HIGH", "EXTREME")
_SEVERITY = {r: i for i, r in enumerate(REGIMES)}
# Upstream labels mapped onto the spec's four regimes.
_ALIASES = {
    "LOW": "LOW", "LOW_VOL": "LOW", "LOW_VOLATILITY": "LOW", "QUIET": "LOW",
    "NORMAL": "NORMAL", "NORMAL_VOL": "NORMAL", "MEDIUM": "NORMAL",
    "HIGH": "HIGH", "HIGH_VOL": "HIGH", "HIGH_VOLATILITY": "HIGH", "ELEVATED": "HIGH",
    "EXTREME": "EXTREME", "EXTREME_VOL": "EXTREME", "EXTREME_VOLATILITY": "EXTREME", "PANIC": "EXTREME",
}


@dataclass(frozen=True)
class VolSizingConfig:
    enabled: bool = True
    mult_low: float = 0.8
    mult_normal: float = 1.0
    mult_high: float = 0.7
    mult_extreme: float = 0.0              # 0 = block new trades; clamped to [0, 0.4]
    vix_low_below: float = 12.0
    vix_high_from: float = 20.0
    vix_extreme_from: float = 30.0
    em_low_below_pct: float = 0.75
    em_high_from_pct: float = 2.0
    em_extreme_from_pct: float = 4.0
    # time to expiry / theta
    dte_expiry_day_mult: float = 0.5       # dte <= 0
    dte_near_days: int = 2
    dte_near_mult: float = 0.75            # 1..dte_near_days
    theta_high_pct: float = 4.0            # |theta/day| as % of premium
    theta_high_mult: float = 0.75
    theta_extreme_pct: float = 8.0
    theta_extreme_mult: float = 0.5


def normalize_regime(label) -> Optional[str]:
    if label is None:
        return None
    return _ALIASES.get(str(label).strip().upper().replace(" ", "_").replace("-", "_"))


def _band(v: float, low_below: float, high_from: float, extreme_from: float) -> str:
    if v >= extreme_from:
        return "EXTREME"
    if v >= high_from:
        return "HIGH"
    if v < low_below:
        return "LOW"
    return "NORMAL"


def classify_vol_regime(
    label=None, vix: Optional[float] = None, em_pct: Optional[float] = None,
    cfg: VolSizingConfig = VolSizingConfig(),
) -> Tuple[str, Dict[str, str]]:
    """(regime, {source: regime}) — the most severe known source; ("UNKNOWN", {}) when none."""
    seen: Dict[str, str] = {}
    lab = normalize_regime(label)
    if lab:
        seen["label"] = lab
    if vix is not None and math.isfinite(vix) and vix > 0:
        seen["vix"] = _band(vix, cfg.vix_low_below, cfg.vix_high_from, cfg.vix_extreme_from)
    if em_pct is not None and math.isfinite(em_pct) and em_pct > 0:
        seen["expected_move"] = _band(abs(em_pct), cfg.em_low_below_pct, cfg.em_high_from_pct,
                                      cfg.em_extreme_from_pct)
    if not seen:
        return "UNKNOWN", seen
    return max(seen.values(), key=lambda r: _SEVERITY[r]), seen


def vol_multiplier(regime: str, cfg: VolSizingConfig = VolSizingConfig()) -> float:
    """Spec §7 table. UNKNOWN -> NORMAL's multiplier. EXTREME is clamped to [0, 0.4]."""
    if not cfg.enabled:
        return 1.0
    if regime == "LOW":
        return cfg.mult_low
    if regime == "HIGH":
        return cfg.mult_high
    if regime == "EXTREME":
        return min(max(cfg.mult_extreme, 0.0), 0.4)
    return cfg.mult_normal


def days_to_expiry(expiry: str, today: dt.date) -> Optional[int]:
    """Calendar days from `today` to an ISO expiry date (YYYY-MM-DD...); None when unparseable."""
    try:
        exp = dt.date.fromisoformat(str(expiry or "").strip()[:10])
    except ValueError:
        return None
    return (exp - today).days


def time_multiplier(
    dte: Optional[int], theta_per_day: Optional[float], premium: Optional[float],
    cfg: VolSizingConfig = VolSizingConfig(),
) -> Tuple[float, Dict[str, object]]:
    """(M_time, detail) = min(M_dte, M_theta). Unknown inputs -> 1.0 for that part."""
    m_dte, m_theta, theta_pct = 1.0, 1.0, None
    if cfg.enabled and dte is not None:
        if dte <= 0:
            m_dte = cfg.dte_expiry_day_mult
        elif dte <= cfg.dte_near_days:
            m_dte = cfg.dte_near_mult
    if cfg.enabled and theta_per_day is not None and premium and premium > 0 and math.isfinite(theta_per_day):
        theta_pct = abs(theta_per_day) / premium * 100.0
        if theta_pct >= cfg.theta_extreme_pct:
            m_theta = cfg.theta_extreme_mult
        elif theta_pct >= cfg.theta_high_pct:
            m_theta = cfg.theta_high_mult
    m = round(min(m_dte, m_theta), 4)
    return m, {"dte": dte, "m_dte": m_dte, "theta_pct_per_day": None if theta_pct is None else round(theta_pct, 4),
               "m_theta": m_theta}


def trade_risk_budget(
    r_base: float, m_vol: float, m_time: float = 1.0,
    r_remaining: Optional[float] = None, r_portfolio: Optional[float] = None,
) -> float:
    """R_trade = min(R_base x M_vol x M_time, R_remaining, R_portfolio); unknown caps are skipped."""
    vals = [max(r_base, 0.0) * max(m_vol, 0.0) * max(m_time, 0.0)]
    for v in (r_remaining, r_portfolio):
        if v is not None:
            vals.append(max(v, 0.0))
    return round(min(vals), 2)


# ── §6 risk per lot ─────────────────────────────────────────────────────

@dataclass(frozen=True)
class RiskLotConfig:
    include_charges: bool = True
    stop_slippage_pct: float = 2.0      # stop-outs fill worse than the trigger: % of the stop premium
    include_entry_spread: bool = True   # entry pays half the spread over mid


def entry_exit_charges_per_lot(entry: float, stop: float, lot: float, rates: ChargeRates) -> Tuple[float, float]:
    """(entry charges, exit-at-stop charges) for ONE lot, one order per leg."""
    buy = leg_charges("BUY", max(entry, 0.0) * lot, 1, rates)["total"]
    sell = leg_charges("SELL", max(stop, 0.0) * lot, 1, rates)["total"]
    return buy, sell


def risk_per_lot(
    entry: float, stop: float, lot: float, rates: Optional[ChargeRates] = None,
    cfg: RiskLotConfig = RiskLotConfig(), spread_pct: Optional[float] = None,
    charges_override: Optional[float] = None,
) -> Dict[str, float]:
    """
    R_lot = (E - SL) x Q + C_estimated + slippage buffer. `charges_override` replaces the
    computed C_estimated (the spec's worked example uses a flat Rs 30).
    """
    price_risk = max(entry - stop, 0.0) * lot
    if charges_override is not None:
        ch = max(charges_override, 0.0)
    elif cfg.include_charges and rates is not None:
        ch = sum(entry_exit_charges_per_lot(entry, stop, lot, rates))
    else:
        ch = 0.0
    slip_unit = max(stop, 0.0) * max(cfg.stop_slippage_pct, 0.0) / 100.0
    if cfg.include_entry_spread and spread_pct is not None and math.isfinite(spread_pct) and spread_pct > 0:
        slip_unit += entry * spread_pct / 200.0
    slip = slip_unit * lot
    return {"price_risk": round(price_risk, 2), "charges": round(ch, 2), "slippage_buffer": round(slip, 2),
            "risk_per_lot": round(price_risk + ch + slip, 2)}


def deploy_budget(total_capital: Optional[float], available: Optional[float],
                  reserve_pct: float, u_max_pct: float) -> Tuple[float, float, float]:
    """Spec §18.3 (reserve, C_deploy, B_new). `available` is already net of pending reservations.
    total_capital None -> available (no separate account size known)."""
    avail = max(float(available or 0.0), 0.0)
    cap = avail if total_capital is None else max(float(total_capital), 0.0)
    reserve = cap * max(reserve_pct, 0.0) / 100.0
    c_deploy = max(0.0, avail - reserve)
    return reserve, c_deploy, min(c_deploy, avail * max(u_max_pct, 0.0) / 100.0)


def floor_lots(numer: Optional[float], per_lot: Optional[float]) -> int:
    if numer is None or per_lot is None or per_lot <= 0 or not math.isfinite(numer):
        return 0
    return max(int(math.floor(numer / per_lot + 1e-9)), 0)


def lots_by_risk(r_allowed: float, r_lot: float) -> int:
    """L_risk = floor(R_allowed / R_lot)."""
    return floor_lots(r_allowed, r_lot)


def lots_by_budget(allocation: float, entry: float, lot: float, entry_charges: float = 0.0) -> int:
    """L_budget = floor(A_i / (E x Q + C_entry))."""
    return floor_lots(allocation, entry * lot + max(entry_charges, 0.0))


def final_lots(limits: Dict[str, Optional[int]]) -> Tuple[int, str]:
    """L = min(applicable limits) as a whole number; ("", 0) when nothing applies."""
    known = {k: int(v) for k, v in limits.items() if v is not None}
    if not known:
        return 0, ""
    k = min(known, key=lambda x: known[x])
    return max(known[k], 0), k


# ── §5 low-capital mode ─────────────────────────────────────────────────

def capital_shortfall(cost_per_lot: Optional[float], funds: Optional[float]) -> Optional[float]:
    """Money missing for ONE whole lot (0 when it already fits; None when the cost is unknown)."""
    if cost_per_lot is None or cost_per_lot <= 0:
        return None
    return round(max(cost_per_lot - max(funds or 0.0, 0.0), 0.0), 2)


def min_capital_shortfall(costs: Iterable[Optional[float]], funds: Optional[float]) -> Optional[float]:
    """Shortfall to the CHEAPEST suitable lot among candidates (None when no cost is known)."""
    vals = [c for c in costs if c is not None and c > 0]
    if not vals:
        return None
    return capital_shortfall(min(vals), funds)


# ── §8 pending-order reservation ────────────────────────────────────────

@dataclass(frozen=True)
class PendingReservation:
    trade_id: str
    symbol: str
    side: str = ""
    capital: float = 0.0      # premium x qty (+ buffer) still promised
    risk: float = 0.0         # stop-loss risk of that quantity
    qty: float = 0.0
    premium: float = 0.0


def reservation_from_approval(trade_id: str, approval: dict, filled_units: float = 0.0) -> Optional[PendingReservation]:
    """
    Capital / risk an ICARE APPROVED payload still holds while it is being executed. Units
    already filled are excluded (they become a position, counted there).
    """
    def f(k):
        try:
            v = float(approval.get(k))
        except (TypeError, ValueError):
            return None
        return v if math.isfinite(v) else None

    lots, lot, prem = f("recommended_lots"), f("lot_size"), f("premium")
    if not lots or not lot or not prem or lots <= 0 or lot <= 0 or prem <= 0:
        return None
    qty = max(lots * lot - max(filled_units, 0.0), 0.0)
    if qty <= 0:
        return None
    margin_lot = f("margin_per_lot") or prem * lot
    risk_lot = f("risk_per_lot") or 0.0
    frac = qty / (lots * lot)
    return PendingReservation(
        trade_id=str(trade_id), symbol=str(approval.get("symbol") or "").upper(),
        side=str(approval.get("side") or "").upper(),
        capital=round(margin_lot * lots * frac, 2), risk=round(risk_lot * lots * frac, 2), qty=qty, premium=prem,
    )


def total_reserved(items: Iterable[PendingReservation]) -> Tuple[float, float]:
    """(capital, risk) reserved for pending orders."""
    cap = risk = 0.0
    for it in items:
        cap += max(it.capital, 0.0)
        risk += max(it.risk, 0.0)
    return round(cap, 2), round(risk, 2)


# ── env loaders (config lives here, not in app/config.py) ───────────────

def vol_sizing_from_env() -> VolSizingConfig:
    d = VolSizingConfig()
    return VolSizingConfig(
        enabled=os.getenv("RISK_VOL_REGIME_SIZING", "1") == "1",
        mult_low=env_float("RISK_VOL_MULT_LOW", d.mult_low),
        mult_normal=env_float("RISK_VOL_MULT_NORMAL", d.mult_normal),
        mult_high=env_float("RISK_VOL_MULT_HIGH", d.mult_high),
        mult_extreme=env_float("RISK_VOL_MULT_EXTREME", d.mult_extreme),
        vix_low_below=env_float("RISK_VIX_LOW_BELOW", d.vix_low_below),
        vix_high_from=env_float("RISK_VIX_HIGH_FROM", d.vix_high_from),
        vix_extreme_from=env_float("RISK_VIX_EXTREME_FROM", d.vix_extreme_from),
        em_low_below_pct=env_float("RISK_EM_LOW_BELOW_PCT", d.em_low_below_pct),
        em_high_from_pct=env_float("RISK_EM_HIGH_FROM_PCT", d.em_high_from_pct),
        em_extreme_from_pct=env_float("RISK_EM_EXTREME_FROM_PCT", d.em_extreme_from_pct),
        dte_expiry_day_mult=env_float("RISK_DTE_EXPIRY_DAY_MULT", d.dte_expiry_day_mult),
        dte_near_days=int(env_float("RISK_DTE_NEAR_DAYS", d.dte_near_days)),
        dte_near_mult=env_float("RISK_DTE_NEAR_MULT", d.dte_near_mult),
        theta_high_pct=env_float("RISK_THETA_HIGH_PCT", d.theta_high_pct),
        theta_high_mult=env_float("RISK_THETA_HIGH_MULT", d.theta_high_mult),
        theta_extreme_pct=env_float("RISK_THETA_EXTREME_PCT", d.theta_extreme_pct),
        theta_extreme_mult=env_float("RISK_THETA_EXTREME_MULT", d.theta_extreme_mult),
    )


def risk_lot_from_env() -> RiskLotConfig:
    d = RiskLotConfig()
    return RiskLotConfig(
        include_charges=os.getenv("RISK_LOT_INCLUDE_CHARGES", "1") == "1",
        stop_slippage_pct=env_float("RISK_STOP_SLIPPAGE_PCT", d.stop_slippage_pct),
        include_entry_spread=os.getenv("RISK_LOT_INCLUDE_SPREAD", "1") == "1",
    )
