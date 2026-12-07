"""
app/icare.py
───────────────────────
Modules 11 + 20 — Intelligent Capital Allocation & Risk Engine (ICARE),
DECISION.md D9. The last decision layer before order execution: decides
WHETHER to trade, HOW MUCH, and whether it is worth the capital at risk.

  1. Trade Quality = 20% trend + 20% expected move + 20% probability
                   + 15% strike + 10% liquidity + 10% greeks + 5% bid-ask
  2. Risk class    >95 A+ (15%) | >=90 A (10%) | >=80 B (7%) | >=70 C (3%)
                   | <70 REJECT (0%).  A Probability decision of
                   SMALL_POSITION caps the allocation at class C's 3%.
  3. Stop loss     premium move for one EM AGAINST the trade (SIE adverse
                   repricing), clamped to [MIN_SL_PCT, MAX_SL_PCT] of premium.
     Target        premium + SIE projected gain for one EM in favour.
  4. EV per lot    gross = p_win x avg_win - (1 - p_win) x avg_loss
                   journal stats once >= min_samples trades (ev_source=journal);
                   a bucket with 0 wins or 0 losses (no avg win / loss) uses the
                   empirical win rate with the model payoff sizes
                   (ev_source=journal_rate); else the model: p = probability/100,
                   win = projected gain, loss = stop distance (ev_source=model).
                   net  = gross - expected round-trip charges per lot
                   (charges.json via app/order_executor/charges.py: buy at the
                   premium, sell at target with p_win / at stop with 1 - p_win,
                   one order per leg, for the sized lot count).
                   Only net EV > min_ev proceeds (`expected_value` is NET;
                   `gross_ev`, `charges`, `charges_per_lot` are reported).
  5. Lots = MIN(margin, risk, capital-allocation, portfolio, liquidity) where
       margin    = available margin / (premium x lot x (1 + buffer))
       risk      = min(MAX_RISK_PER_TRADE, capital x MAX_RISK_PCT) / (SL pts x lot)
       capital   = capital x class% / (premium x lot)
       portfolio = min(MAX_LOTS_PER_TRADE, remaining portfolio-risk budget / risk per lot),
                   0 once MAX_OPEN_TRADES are open
       liquidity = Module 7 final_entry_size (lots), when published
       daily_loss_room = (daily loss limit - today's loss) / risk per lot, so a
                   stop-out cannot take the day past the limit
       sector_exposure = (capital x max sector % - sector premium deployed) / cost per lot
  6. Portfolio protection rejects: kill switch (md:control:kill_switch), margin
     utilization, daily loss (day_pnl <= -limit, same boundary as Trade Ranking;
     an unknown day PnL fails closed), portfolio risk, open-trade count, one
     position per underlying, sector exposure (sector map optional — flagged if absent).
  7. Module 18 re-entries (DECISION.md §5 T10/T11): a 6th limit `reentry_cap`
     (never above the original trade's lots); rejected while Module 18 runs in
     shadow mode (`tsl_shadow_mode`); any entry for a (symbol, side) blocked
     after two failed re-entries is rejected (`reentry_blocked`).
     A stock in NSE's F&O ban period (md:fo:ban) is rejected (`fo_ban_period`).
  8. Module 13 (DECISION.md §6 R16): a Trade Ranking CONDITIONAL candidate
     (aggressive profile only) is capped at class C's 3%, like SMALL_POSITION.
  9. Spec §18 Risk Management (app/risk_management.py, app/correlation_risk.py):
       R_trade  = min(R_base x M_vol x M_time, daily-loss room, portfolio room)
                  M_vol  LOW 0.8 | NORMAL 1.0 | HIGH 0.7 | EXTREME 0-0.4 (0 = reject
                         `vol_regime_extreme`); regime = most severe of the label /
                         India VIX / |expected move| %; unknown -> NORMAL (flagged)
                  M_time expiry day 0.5 | 1-2 days 0.75; theta >= 4 %/day 0.75, >= 8 % 0.5
                  (the old Module 17 baseline factor still multiplies when enabled)
       R_lot    = (E - SL) x Q + entry/exit charges + slippage buffer
                  (risk_per_lot; `price_risk_per_lot` keeps the bare (E - SL) x Q)
       capital  = max_capital / (E x Q + entry charges)   (L_budget)
       correlation = (capital x max correlated % - correlated premium) / cost per lot
       Pending approvals still being executed reserve their margin and stop risk
       (PortfolioState.reserved_capital / reserved_risk), so funds are never used twice.
       Low-capital mode: when no whole lot fits the money, `capital_shortfall` reports
       the amount missing for one lot (flag LOW_CAPITAL) — the trade is never forced.

  10. Portfolio Intelligence entry gate (app/portfolio_intel/gate.py, PI_GATE_MODE=enforce):
       `pi_block_reasons` reject the entry (recommender REJECT / WAIT, allow_new_entries=false,
       per-candidate WAIT / REJECT); `pi_risk_multiplier` (<= 1) replaces M_vol only when lower:
       M_vol = min(spec table M_vol(regime), risk_multiplier) — ONE volatility factor, never both;
       `pi_lot_factor` (non-volatility REDUCE_SIZE) and `pi_max_lots` (recommender's lots for this
       contract) add the limit `portfolio_intel` = min(floor(L x factor), max_lots) <= L; a cut
       to 0 lots rejects (`portfolio_intel_zero_lots`). Never scales up.

  11. Momentum shortlist gate (app/momentum_scan.py, MOMENTUM_GATE_MODE=enforce):
       `momentum_block_reasons` reject a fresh entry whose stock is not on today's
       md:momentum:shortlist (`momentum_not_shortlisted`), is shortlisted for the other
       side (`momentum_side_mismatch`), or when the shortlist is missing / stale
       (`momentum_shortlist_unavailable` / `momentum_shortlist_stale`). Re-entries are exempt.

  12. Spec §18.3 deployable budget (DEPLOY_MODE, default shadow; enforce adds the limit):
       reserve      = total capital x RESERVE_PCT            (protected: never used for new entries)
       C_deploy     = max(0, available margin - pending reservations - reserve)
       B_new        = min(C_deploy, available x U_MAX_PCT)
       deploy_budget lots = floor(B_new / cost per lot). Because the reserve is a share of TOTAL
       capital, successive approvals cannot drain the account below it (post-trade utilisation cap).
  13. Spec §18.4 score-weighted share (SCORE_ALLOC_MODE, default shadow; enforce adds the limit):
       A_i = W_i x B_new: the score WEIGHT W_i comes from run_capital_alloc's batch
       (md:capital:alloc:latest:{SYM}), B_new is ICARE's own fresh deploy budget above; lots =
       floor(A_i / cost per lot). The engine's own lots (fixed 30% SL) are NOT used: the risk limit
       stays ICARE's stop. A candidate the engine gave one "minimum affordable lot" keeps one lot
       when B_new covers it.
       Missing / stale / other-side allocation -> `score_alloc_unavailable` / `score_alloc_side_mismatch`.
  14. Spec §18.9: EXEC_MODE=live with an unverified broker snapshot (missing, stale, errored or the
       paper-ledger fallback) -> `account_stale`: no approval on made-up capital.

Confidence never lifts risk above the per-trade / daily / portfolio caps
(design's closing rule): every cap is inside the MIN() or a hard reject.

Missing quality components count 0 (conservative for a capital decision).

No I/O here — Redis wiring lives in run_icare.py.
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field
from typing import Dict, List, Optional

from app.correlation_risk import CorrelationConfig, correlation_room
from app.order_executor.charges import ChargeRates, load_rates
from app.order_executor.charges import charges as leg_charges
from app.risk_management import (
    RiskLotConfig, VolSizingConfig, capital_shortfall, classify_vol_regime, entry_exit_charges_per_lot,
    time_multiplier, trade_risk_budget, vol_multiplier,
)
from app.risk_management import risk_per_lot as spec_risk_per_lot

QUALITY_WEIGHTS = {
    "trend": 0.20,
    "expected_move": 0.20,
    "probability": 0.20,
    "strike": 0.15,
    "liquidity": 0.10,
    "greeks": 0.10,
    "bidask": 0.05,
}

ALLOWED_PROB_DECISIONS = frozenset({"SMALL_POSITION", "TRADE", "HIGH_CONVICTION"})
SMALL_POSITION_MAX_ALLOC_PCT = 3.0


@dataclass(frozen=True)
class ICAREConfig:
    max_risk_per_trade: float = 7500.0      # design example
    max_risk_pct: float = 2.0               # and never more than 2% of capital
    max_lots_per_trade: int = 10
    max_open_trades: int = 5
    max_margin_util_pct: float = 80.0
    # spec §18.3 / §18.4 (modes: off | shadow | enforce)
    deploy_mode: str = "shadow"
    reserve_pct: float = 20.0               # protected reserve, % of total capital
    u_max_pct: float = 80.0                 # max share of available funds deployable
    score_alloc_mode: str = "shadow"
    daily_loss_limit_pct: float = 2.0
    max_portfolio_risk_pct: float = 5.0
    max_sector_exposure_pct: float = 30.0
    min_sl_pct: float = 10.0
    max_sl_pct: float = 30.0
    # Trade Structuring smart SL (25 % / below structure): ICARE keeps the TIGHTER of its own
    # EM-based stop and this one, never tighter than min_sl_pct.
    use_structure_sl: bool = True
    margin_buffer_pct: float = 1.0          # charges / slippage headroom on premium
    min_ev: float = 0.0
    min_history_samples: int = 30
    include_charges: bool = True            # net EV = gross - round-trip charges
    # Module 17 dynamic risk: factor = clamp(baseline / expected-move %, min, max) scales MAX_RISK.
    # baseline 0 disables it (factor 1.0). max_factor 1.0 => risk is only ever cut, never raised.
    vol_risk_baseline_pct: float = 0.0
    vol_risk_min_factor: float = 0.5
    vol_risk_max_factor: float = 1.0
    charge_rates: ChargeRates = field(default_factory=load_rates)
    # Spec §18: volatility-regime / time-to-expiry multipliers, charges + slippage in R_lot,
    # correlated-exposure cap (app/risk_management.py, app/correlation_risk.py)
    vol_sizing: VolSizingConfig = field(default_factory=VolSizingConfig)
    risk_lot: RiskLotConfig = field(default_factory=RiskLotConfig)
    correlation: CorrelationConfig = field(default_factory=CorrelationConfig)
    # Lot-sizing brief: "expected holding time" and "market phase" as sizing inputs.
    # CUT-ONLY risk multipliers (each clamped to 0..1); empty = neutral 1.0 (the default).
    #   phase_risk_mult  {"BREAKOUT": 0.8, ...}     SIE market_phase -> factor
    #   hold_risk_mult   ((120, 0.75), (240, 0.5))  planned hold >= minutes -> factor (largest match)
    phase_risk_mult: Dict[str, float] = field(default_factory=dict)
    hold_risk_mult: tuple = ()


@dataclass(frozen=True)
class ICAREInputs:
    symbol: str
    side: str
    tradingsymbol: str
    strike: float
    premium: Optional[float]
    lot_size: Optional[float]
    probability: Optional[float]
    probability_decision: str
    probability_reject_reasons: List[str] = field(default_factory=list)
    # Trade-quality components (0..100)
    trend: Optional[float] = None
    expected_move_score: Optional[float] = None
    strike_score: Optional[float] = None
    liquidity: Optional[float] = None
    greeks: Optional[float] = None
    bidask: Optional[float] = None
    # Per-unit premium projections from SIE
    projected_gain: Optional[float] = None
    adverse_change: Optional[float] = None
    # Journal history (bucket summary)
    history_samples: int = 0
    history_win_rate: Optional[float] = None
    history_avg_win_pct: Optional[float] = None
    history_avg_loss_pct: Optional[float] = None
    liquidity_max_lots: Optional[float] = None
    sector: str = ""
    # Module 18 re-entry / block
    reentry_max_lots: Optional[float] = None
    reentry_shadow: bool = False
    blocked: bool = False
    # NSE F&O ban period (md:fo:ban, run_fo_universe.py): no fresh positions
    fo_banned: bool = False
    # Module 13: Trade Ranking CONDITIONAL (60-69) is capped like SMALL_POSITION
    rank_conditional: bool = False
    # Module 17: |expected move| as % of spot (volatility proxy); None = unknown (factor 1.0)
    expected_move_pct: Optional[float] = None
    # Spec §18 inputs (all optional; unknown -> neutral 1.0 multipliers, flagged)
    vol_regime: str = ""                         # upstream label LOW / NORMAL / HIGH / EXTREME
    vix: Optional[float] = None                  # India VIX
    days_to_expiry: Optional[int] = None
    theta_per_day: Optional[float] = None        # Rs per unit per day (sign ignored)
    spread_pct: Optional[float] = None           # entry half-spread joins the slippage buffer
    correlated_exposure: Optional[float] = None  # premium in positions aligned with this one (None = unchecked)
    # Portfolio Intelligence entry gate (enforce mode only; defaults = no effect)
    pi_block_reasons: List[str] = field(default_factory=list)
    pi_risk_multiplier: Optional[float] = None   # <= 1; M_vol = min(table, this)
    pi_lot_factor: Optional[float] = None        # <= 1; non-volatility REDUCE_SIZE
    pi_max_lots: Optional[float] = None          # recommender's lots for this contract
    # Momentum shortlist gate (run_momentum_scan.py; MOMENTUM_GATE_MODE=enforce only)
    momentum_block_reasons: List[str] = field(default_factory=list)
    # Trade Structuring Engine smart SL (premium price) for THIS contract; None = not available
    structure_stop: Optional[float] = None
    structure_sl_source: str = ""                # fixed_pct / structure
    # spec §18.4 score-weighted share A_i (Rs) from run_capital_alloc; None + reason when unusable
    score_alloc_weight: Optional[float] = None   # W_i (0..1); None + reason when unusable
    score_alloc_min_lot: bool = False            # engine's low-capital "minimum affordable lot"
    score_alloc_reason: str = ""                 # "" | unavailable | side_mismatch
    # SIE context for the phase / hold risk multipliers ("" / None = neutral)
    market_phase: str = ""
    hold_minutes: Optional[float] = None


@dataclass(frozen=True)
class PortfolioState:
    total_capital: float
    available_margin: float
    margin_utilization_pct: float
    day_pnl: float
    open_positions: int
    open_risk: float
    sector_exposure: Dict[str, float] = field(default_factory=dict)   # sector -> premium deployed
    open_symbols: frozenset = frozenset()                               # underlyings with an open position
    day_pnl_known: bool = True          # False -> realized PnL unknown: fail closed (daily_loss_unknown)
    kill_switch: bool = False           # md:control:kill_switch == "1"
    reserved_capital: float = 0.0       # margin promised to approvals still being executed
    reserved_risk: float = 0.0          # their stop-loss risk
    account_verified: bool = True       # False -> live mode on an unverified broker snapshot (account_stale)


@dataclass(frozen=True)
class ICAREResult:
    status: str                         # "APPROVED" / "REJECTED"
    symbol: str
    side: str
    tradingsymbol: str
    strike: float
    trade_quality: float
    quality_components: Dict[str, Optional[float]]
    risk_class: str
    allocation_pct: float
    max_capital: float
    premium: Optional[float]
    lot_size: Optional[float]
    stop_loss_premium: Optional[float]
    target_premium: Optional[float]
    sl_points: Optional[float]
    expected_value: Optional[float]     # per lot
    ev_source: str
    win_probability: Optional[float]
    margin_per_lot: Optional[float]
    risk_per_lot: Optional[float]
    max_risk_allowed: float
    lots_by_margin: Optional[int]
    lots_by_risk: Optional[int]
    lots_by_capital: Optional[int]
    lots_by_portfolio: Optional[int]
    lots_by_liquidity: Optional[int]
    recommended_lots: int
    limiting_factor: str
    margin_used: float
    expected_max_loss: float
    expected_reward: float
    reward_risk: Optional[float]
    reasons: List[str]
    flags: List[str]
    gross_ev: Optional[float] = None            # per lot, before charges
    charges: Optional[float] = None             # expected round-trip charges, whole position
    charges_per_lot: Optional[float] = None
    lots_by_sector: Optional[int] = None
    lots_by_daily_loss: Optional[int] = None
    daily_loss_room: Optional[float] = None
    vol_risk_factor: float = 1.0                # Module 17 multiplier applied to max_risk_allowed
    vol_regime: str = "UNKNOWN"                 # spec §18.7
    vol_regime_sources: Dict[str, str] = field(default_factory=dict)
    vol_multiplier: float = 1.0
    time_multiplier: float = 1.0
    time_detail: Dict[str, object] = field(default_factory=dict)
    risk_factor: float = 1.0                    # vol x regime x time x phase x hold multipliers
    phase_multiplier: float = 1.0
    hold_multiplier: float = 1.0
    trade_risk_budget: Optional[float] = None   # min(R_base x M, daily room, portfolio room)
    price_risk_per_lot: Optional[float] = None  # (E - SL) x Q only
    risk_charges_per_lot: Optional[float] = None
    risk_slippage_per_lot: Optional[float] = None
    cost_per_lot: Optional[float] = None        # E x Q + entry charges
    lots_by_correlation: Optional[int] = None
    correlated_exposure: Optional[float] = None
    reserved_capital: float = 0.0
    reserved_risk: float = 0.0
    capital_shortfall: Optional[float] = None   # low-capital mode: money missing for ONE lot
    pi_risk_multiplier: Optional[float] = None  # Portfolio Intelligence multiplier that replaced M_vol (if lower)
    lots_by_portfolio_intel: Optional[int] = None
    reserve_capital: Optional[float] = None     # spec §18.3 protected reserve
    deploy_budget: Optional[float] = None       # B_new
    lots_by_deploy_budget: Optional[int] = None
    score_alloc_capital: Optional[float] = None  # A_i
    lots_by_score_alloc: Optional[int] = None
    sl_source: str = ""                          # icare_em / structuring_fixed_pct / structuring_structure
    icare_sl_points: Optional[float] = None      # ICARE's own EM-based stop distance (before the tighter pick)

    def to_dict(self) -> dict:
        return asdict(self)


# ── Steps ───────────────────────────────────────────────────────────────

def pick_stop_points(premium: float, icare_pts: float, structure_stop: Optional[float],
                     structure_src: str, cfg: "ICAREConfig") -> tuple:
    """(stop distance, source): the tighter of ICARE's EM stop and the structuring smart SL,
    floored at min_sl_pct of premium (a stop inside normal premium noise is not a stop)."""
    s = _finite(structure_stop)
    if not cfg.use_structure_sl or s is None or s <= 0 or s >= premium:
        return icare_pts, "icare_em"
    s_pts = premium - s
    if s_pts >= icare_pts:
        return icare_pts, "icare_em"
    floor = premium * cfg.min_sl_pct / 100.0
    return round(max(s_pts, floor), 4), "structuring_" + (structure_src or "smart_sl")


def _finite(v) -> Optional[float]:
    """float(v), or None when missing / unparseable / NaN / inf (NaN is missing, never 100)."""
    if v is None or v == "":
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def _clip(v: float, lo: float = 0.0, hi: float = 100.0) -> float:
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return lo
    return max(lo, min(hi, v))


def trade_quality(components: Dict[str, Optional[float]]) -> float:
    return round(sum(_clip(_finite(components.get(k)) or 0.0) * w for k, w in QUALITY_WEIGHTS.items()), 4)


def classify_risk(quality: float) -> tuple[str, float]:
    if quality > 95:
        return "A+", 15.0
    if quality >= 90:
        return "A", 10.0
    if quality >= 80:
        return "B", 7.0
    if quality >= 70:
        return "C", 3.0
    return "REJECT", 0.0


def stop_loss_points(premium: float, adverse_change: Optional[float], cfg: ICAREConfig) -> float:
    lo = premium * cfg.min_sl_pct / 100.0
    hi = premium * cfg.max_sl_pct / 100.0
    if adverse_change is None:
        return round(hi, 4)
    return round(max(lo, min(hi, -adverse_change)), 4)


def _ev_terms(
    inp: ICAREInputs, premium: float, sl_pts: float, gain: Optional[float], cfg: ICAREConfig
) -> Optional[tuple[float, float, float, str]]:
    """(p_win, win per unit, loss per unit, source) or None when nothing is known."""
    wr = _finite(inp.history_win_rate)
    aw, al = _finite(inp.history_avg_win_pct), _finite(inp.history_avg_loss_pct)
    enough = inp.history_samples >= cfg.min_history_samples and wr is not None
    if enough and aw is not None and al is not None:
        return min(max(wr, 0.0), 1.0), aw / 100.0 * premium, al / 100.0 * premium, "journal"
    if enough and gain is not None:
        # 0 wins or 0 losses in the bucket (no avg win / loss): the empirical
        # rate is still the evidence; payoff sizes come from the model.
        return min(max(wr, 0.0), 1.0), gain, sl_pts, "journal_rate"
    prob = _finite(inp.probability)
    if prob is not None and gain is not None:
        return _clip(prob) / 100.0, gain, sl_pts, "model"
    return None


def expected_value(
    inp: ICAREInputs, premium: float, lot: float, sl_pts: float, gain: float, cfg: ICAREConfig
) -> tuple[Optional[float], str, Optional[float]]:
    """(GROSS EV per lot — before charges, source, win probability used). See ev_breakdown for net."""
    t = _ev_terms(inp, premium, sl_pts, gain, cfg)
    if t is None:
        return None, "none", None
    p, win, loss, source = t
    return round(p * win * lot - (1.0 - p) * loss * lot, 2), source, round(p, 4)


def round_trip_charges(
    premium: float, lot: float, lots: int, p_win: float, win_pts: float, loss_pts: float, rates: ChargeRates,
) -> float:
    """
    Expected brokerage + statutory charges (Rs) for `lots` lots: buy at the
    premium, sell at premium + win (prob p_win) or premium - loss (1 - p_win),
    one order per leg.
    """
    qty = lot * max(int(lots), 1)
    buy = leg_charges("BUY", premium * qty, 1, rates)["total"]
    sell_win = leg_charges("SELL", (premium + win_pts) * qty, 1, rates)["total"]
    sell_loss = leg_charges("SELL", max(premium - loss_pts, 0.0) * qty, 1, rates)["total"]
    return round(buy + p_win * sell_win + (1.0 - p_win) * sell_loss, 2)


def ev_breakdown(
    inp: ICAREInputs, premium: float, lot: float, sl_pts: float, gain: Optional[float], cfg: ICAREConfig,
    lots: int = 1,
) -> Optional[Dict[str, object]]:
    """
    {gross_ev, charges, charges_per_lot, net_ev, source, p_win} for `lots` lots
    (gross / net per lot; charges for the whole position). None when unknown.
    """
    t = _ev_terms(inp, premium, sl_pts, gain, cfg)
    if t is None:
        return None
    p, win, loss, source = t
    n = max(int(lots), 1)
    gross = round(p * win * lot - (1.0 - p) * loss * lot, 2)
    total = round_trip_charges(premium, lot, n, p, win, loss, cfg.charge_rates) if cfg.include_charges else 0.0
    per_lot = round(total / n, 2)
    return {
        "gross_ev": gross,
        "charges": total,
        "charges_per_lot": per_lot,
        "net_ev": round(gross - total / n, 2),
        "source": source,
        "p_win": round(p, 4),
    }


def daily_loss_room(capital: float, day_pnl: float, limit_pct: float) -> float:
    """Loss still allowed today: limit - today's loss (profits never extend it), >= 0."""
    limit = max(capital, 0.0) * limit_pct / 100.0
    return round(max(limit - max(-(day_pnl or 0.0), 0.0), 0.0), 2)


def _floor_lots(numer: float, per_lot: float) -> int:
    if per_lot <= 0:
        return 0
    return max(int(math.floor(numer / per_lot + 1e-9)), 0)


def deployable_budget(capital: float, available: float, cfg: ICAREConfig) -> tuple[float, float]:
    """
    Spec §18.3 (reserve, B_new). reserve = total capital x reserve_pct (a share of TOTAL capital, so it
    does not shrink as money is deployed); C_deploy = max(0, available - reserve);
    B_new = min(C_deploy, available x u_max_pct). `available` is already net of pending reservations.
    """
    cap, avail = max(capital, 0.0), max(available, 0.0)
    reserve = cap * max(cfg.reserve_pct, 0.0) / 100.0
    c_deploy = max(0.0, avail - reserve)
    return reserve, min(c_deploy, avail * max(cfg.u_max_pct, 0.0) / 100.0)


def margin_per_lot(premium: float, lot: float, cfg: ICAREConfig) -> float:
    return round(premium * lot * (1.0 + cfg.margin_buffer_pct / 100.0), 2)


def vol_risk_factor(expected_move_pct: Optional[float], cfg: ICAREConfig) -> float:
    """
    Module 17 dynamic risk: clamp(baseline / expected-move %, min, max). Higher expected
    volatility than the baseline shrinks the risk budget. 1.0 when disabled (baseline <= 0)
    or the move is unknown / non-positive (never guesses a bigger budget).
    """
    base = cfg.vol_risk_baseline_pct
    if not base or base <= 0 or expected_move_pct is None or expected_move_pct <= 0:
        return 1.0
    lo = max(cfg.vol_risk_min_factor, 0.0)
    hi = max(cfg.vol_risk_max_factor, lo)
    return round(min(max(base / expected_move_pct, lo), hi), 4)


def phase_multiplier(phase: str, cfg: ICAREConfig) -> float:
    m = _finite((cfg.phase_risk_mult or {}).get((phase or "").strip().upper()))
    return 1.0 if m is None else min(max(m, 0.0), 1.0)


def hold_multiplier(hold_minutes: Optional[float], cfg: ICAREConfig) -> float:
    h = _finite(hold_minutes)
    if h is None:
        return 1.0
    hits = [m for mins, m in (cfg.hold_risk_mult or ()) if h >= mins]
    return 1.0 if not hits else min(max(min(hits), 0.0), 1.0)


def parse_mult_table(raw: str, numeric_keys: bool = False):
    """'A:0.5,B:0.8' -> {A: 0.5, ...}; numeric_keys -> sorted ((120.0, 0.75), ...). Bad pairs skipped."""
    out = {}
    for part in (raw or "").split(","):
        k, _, v = part.partition(":")
        try:
            val = float(v)
            key = float(k) if numeric_keys else k.strip().upper()
        except ValueError:
            continue
        if key != "" and math.isfinite(val):
            out[key] = val
    return tuple(sorted(out.items())) if numeric_keys else out


def max_risk_allowed(capital: float, cfg: ICAREConfig, factor: float = 1.0) -> float:
    return round(min(cfg.max_risk_per_trade, max(capital, 0.0) * cfg.max_risk_pct / 100.0) * factor, 2)


def presize_lots(
    premium: float, lot: float, sl_pts: float, available_margin: float, capital: float,
    liquidity_max_lots: Optional[float], cfg: ICAREConfig, risk_room: Optional[float] = None,
) -> Dict[str, int]:
    """
    Lot limits that need no trade-quality class or portfolio state (margin,
    risk, per-trade cap, liquidity) — the Trade Ranking pre-sizing check
    (DECISION.md §6 R10). ICARE's evaluate() applies the same formulas plus
    the capital-allocation and portfolio limits.
    """
    # R_lot = (E - SL) x Q + charges + slippage buffer (spec §18.6), same as evaluate()
    r_lot = spec_risk_per_lot(premium, premium - sl_pts, lot, cfg.charge_rates, cfg.risk_lot)["risk_per_lot"]
    limits = {
        "margin": _floor_lots(available_margin, margin_per_lot(premium, lot, cfg)),
        "risk": _floor_lots(max_risk_allowed(capital, cfg), r_lot),
        "max_lots_per_trade": cfg.max_lots_per_trade,
    }
    if liquidity_max_lots is not None:
        limits["liquidity"] = max(int(math.floor(liquidity_max_lots)), 0)
    if risk_room is not None:
        limits["daily_loss_room"] = _floor_lots(risk_room, r_lot)
    return limits


def evaluate(inp: ICAREInputs, pf: PortfolioState, cfg: Optional[ICAREConfig] = None) -> ICAREResult:
    cfg = cfg or ICAREConfig()
    reasons: List[str] = []
    flags: List[str] = []

    probability = _finite(inp.probability)
    comps = {
        "trend": _finite(inp.trend),
        "expected_move": _finite(inp.expected_move_score),
        "probability": probability,
        "strike": _finite(inp.strike_score),
        "liquidity": _finite(inp.liquidity),
        "greeks": _finite(inp.greeks),
        "bidask": _finite(inp.bidask),
    }
    quality = trade_quality(comps)
    risk_class, alloc_pct = classify_risk(quality)
    decision = (inp.probability_decision or "").strip().upper()
    if decision == "SMALL_POSITION" and alloc_pct > SMALL_POSITION_MAX_ALLOC_PCT:
        alloc_pct = SMALL_POSITION_MAX_ALLOC_PCT
        flags.append("SMALL_POSITION_CAP")
    if inp.rank_conditional and alloc_pct > SMALL_POSITION_MAX_ALLOC_PCT:
        alloc_pct = SMALL_POSITION_MAX_ALLOC_PCT
        flags.append("CONDITIONAL_CAP")

    capital = max(_finite(pf.total_capital) or 0.0, 0.0)
    max_capital = round(capital * alloc_pct / 100.0, 2)
    vol_factor = vol_risk_factor(_finite(inp.expected_move_pct), cfg)
    if vol_factor != 1.0:
        flags.append("VOL_RISK_SCALED")
    regime, regime_src = classify_vol_regime(inp.vol_regime, _finite(inp.vix), _finite(inp.expected_move_pct),
                                             cfg.vol_sizing)
    m_vol = vol_multiplier(regime, cfg.vol_sizing)
    m_time, time_detail = time_multiplier(inp.days_to_expiry, _finite(inp.theta_per_day), _finite(inp.premium),
                                          cfg.vol_sizing)
    if cfg.vol_sizing.enabled:
        if regime == "UNKNOWN":
            flags.append("VOL_REGIME_UNKNOWN")
        if m_vol != 1.0:
            flags.append(f"VOL_REGIME_{regime}")
        if m_time != 1.0:
            flags.append("TIME_DECAY_SCALED")
    pi_rm = _finite(inp.pi_risk_multiplier)
    if pi_rm is not None:
        pi_rm = min(max(pi_rm, 0.0), 1.0)
        if pi_rm < m_vol:            # one volatility factor: the more conservative of the two
            m_vol = pi_rm
            flags.append("PI_RISK_MULTIPLIER")
    m_phase = phase_multiplier(inp.market_phase, cfg)
    m_hold = hold_multiplier(inp.hold_minutes, cfg)
    if m_phase != 1.0:
        flags.append("PHASE_RISK_SCALED")
    if m_hold != 1.0:
        flags.append("HOLD_RISK_SCALED")
    risk_factor = round(vol_factor * m_vol * m_time * m_phase * m_hold, 4)
    max_risk = max_risk_allowed(capital, cfg, risk_factor)
    reserved_cap = max(_finite(pf.reserved_capital) or 0.0, 0.0)
    reserved_risk = max(_finite(pf.reserved_risk) or 0.0, 0.0)
    avail_margin = max((_finite(pf.available_margin) or 0.0) - reserved_cap, 0.0)
    open_risk = (_finite(pf.open_risk) or 0.0) + reserved_risk
    if reserved_cap > 0 or reserved_risk > 0:
        flags.append("PENDING_RESERVED")

    # ── Gates that need no sizing ──
    if decision not in ALLOWED_PROB_DECISIONS:
        reasons.append(f"probability_{decision.lower() or 'missing'}")
        reasons.extend(f"prob:{r}" for r in inp.probability_reject_reasons)
    if risk_class == "REJECT":
        reasons.append("trade_quality_below_70")
    if cfg.vol_sizing.enabled and regime == "EXTREME" and m_vol <= 0:
        reasons.append("vol_regime_extreme")

    premium, lot = _finite(inp.premium), _finite(inp.lot_size)
    if not premium or premium <= 0:
        reasons.append("no_premium")
    if not lot or lot <= 0:
        reasons.append("no_lot_size")
    gain = _finite(inp.projected_gain)
    if gain is None or gain <= 0:
        reasons.append("no_projected_gain")

    # ── Portfolio protection ──
    if not pf.account_verified:
        reasons.append("account_stale")
    if pf.kill_switch:
        reasons.append("kill_switch_active")
    if pf.margin_utilization_pct > cfg.max_margin_util_pct:
        reasons.append("margin_utilization_exceeded")
    day_room = daily_loss_room(capital, _finite(pf.day_pnl) or 0.0, cfg.daily_loss_limit_pct)
    if not pf.day_pnl_known:
        reasons.append("daily_loss_unknown")
    elif capital > 0 and day_room <= 0:          # day_pnl <= -limit (same boundary as Trade Ranking)
        reasons.append("daily_loss_limit_hit")
    portfolio_risk_cap = capital * cfg.max_portfolio_risk_pct / 100.0
    if open_risk >= portfolio_risk_cap:
        reasons.append("portfolio_risk_exceeded")
    if pf.open_positions >= cfg.max_open_trades:
        reasons.append("max_open_trades")
    if inp.symbol.upper() in pf.open_symbols:
        reasons.append("position_already_open")
    if inp.blocked:
        reasons.append("reentry_blocked")
    if inp.fo_banned:
        reasons.append("fo_ban_period")
    if inp.reentry_shadow:
        reasons.append("tsl_shadow_mode")
    for code in list(inp.pi_block_reasons) + list(inp.momentum_block_reasons):
        if code not in reasons:
            reasons.append(code)

    sl_pts = stop = target = margin_lot = risk_per_lot = ev = p_win = None
    icare_pts, sl_source = None, ""
    gross_ev = charges_total = charges_lot = None
    price_risk = risk_ch = risk_slip = cost_per_lot = lots_corr = shortfall = None
    ev_source = "none"
    lots_margin = lots_risk = lots_capital = lots_portfolio = lots_liq = lots_sector = lots_daily = None
    lots_pi = None
    lots_deploy = lots_alloc = None
    reserve_cap, deploy_budget = deployable_budget(capital, avail_margin, cfg)
    w_alloc = _finite(inp.score_alloc_weight)
    alloc_cap = None if w_alloc is None else round(min(max(w_alloc, 0.0), 1.0) * deploy_budget, 2)
    final = 0
    limiting = ""
    portfolio_room = max(portfolio_risk_cap - open_risk, 0.0)
    risk_budget = trade_risk_budget(max_risk, 1.0, 1.0, day_room if capital > 0 else None, portfolio_room)

    if premium and premium > 0 and lot and lot > 0:
        icare_pts = stop_loss_points(premium, _finite(inp.adverse_change), cfg)
        sl_pts, sl_source = pick_stop_points(premium, icare_pts, inp.structure_stop, inp.structure_sl_source, cfg)
        stop = round(premium - sl_pts, 4)
        entry_ch = (entry_exit_charges_per_lot(premium, stop, lot, cfg.charge_rates)[0]
                    if cfg.risk_lot.include_charges else 0.0)
        cost_per_lot = round(premium * lot + entry_ch, 2)          # L_budget denominator: E x Q + C_entry
        margin_lot = margin_per_lot(premium, lot, cfg)
        rl = spec_risk_per_lot(premium, stop, lot, cfg.charge_rates, cfg.risk_lot, _finite(inp.spread_pct))
        risk_per_lot, price_risk = rl["risk_per_lot"], rl["price_risk"]
        risk_ch, risk_slip = rl["charges"], rl["slippage_buffer"]

        lots_margin = _floor_lots(avail_margin, margin_lot)
        lots_risk = _floor_lots(max_risk, risk_per_lot)
        lots_capital = _floor_lots(max_capital, cost_per_lot)
        budget = portfolio_room
        lots_portfolio = 0 if pf.open_positions >= cfg.max_open_trades else min(
            cfg.max_lots_per_trade, _floor_lots(budget, risk_per_lot)
        )
        limits = {
            "margin": lots_margin,
            "risk": lots_risk,
            "capital_allocation": lots_capital,
            "portfolio": lots_portfolio,
        }
        if capital > 0:
            # A stop-out of the whole position must not take the day past the limit.
            lots_daily = _floor_lots(day_room, risk_per_lot)
            limits["daily_loss_room"] = lots_daily
        if inp.liquidity_max_lots is not None:
            lots_liq = max(int(math.floor(inp.liquidity_max_lots)), 0)
            limits["liquidity"] = lots_liq
        if inp.reentry_max_lots is not None:
            limits["reentry_cap"] = max(int(math.floor(inp.reentry_max_lots)), 0)

        # Sector exposure: existing premium deployed + lots x cost must stay <= cap.
        if inp.sector:
            if capital > 0:
                room = capital * cfg.max_sector_exposure_pct / 100.0 - pf.sector_exposure.get(inp.sector, 0.0)
                lots_sector = _floor_lots(max(room, 0.0), premium * lot)   # premium deployed (exposure measure)
                limits["sector_exposure"] = lots_sector
                if lots_sector <= 0:
                    reasons.append("sector_exposure_exceeded")
        else:
            flags.append("SECTOR_UNCHECKED")

        # Correlated exposure (spec §18.8): premium already deployed in aligned positions.
        corr_exp = _finite(inp.correlated_exposure)
        if corr_exp is not None and capital > 0:
            lots_corr = _floor_lots(correlation_room(capital, corr_exp, cfg.correlation), premium * lot)
            limits["correlation"] = lots_corr
            if lots_corr <= 0:
                reasons.append("correlated_exposure_exceeded")
        elif corr_exp is None:
            flags.append("CORRELATION_UNCHECKED")

        # Spec §18.3 deployable budget / §18.4 score-weighted share (shadow: reported + flagged only).
        if cfg.deploy_mode in ("shadow", "enforce") and capital > 0:
            lots_deploy = _floor_lots(deploy_budget, cost_per_lot)
            if cfg.deploy_mode == "enforce":
                limits["deploy_budget"] = lots_deploy
            elif lots_deploy < min(limits.values()):
                flags.append("DEPLOY_BUDGET_SHADOW")
        if cfg.score_alloc_mode in ("shadow", "enforce"):
            if alloc_cap is not None:
                lots_alloc = _floor_lots(max(alloc_cap, 0.0), cost_per_lot)
                if lots_alloc < 1 and inp.score_alloc_min_lot and deploy_budget >= cost_per_lot:
                    lots_alloc = 1                       # §18.5 minimum affordable lot
            if cfg.score_alloc_mode == "enforce":
                if lots_alloc is None:
                    reasons.append(f"score_alloc_{inp.score_alloc_reason or 'unavailable'}")
                else:
                    limits["score_allocation"] = lots_alloc
            elif lots_alloc is None:
                flags.append(f"SCORE_ALLOC_SHADOW_{(inp.score_alloc_reason or 'unavailable').upper()}")
            elif lots_alloc < min(limits.values()):
                flags.append("SCORE_ALLOC_SHADOW")

        # Portfolio Intelligence REDUCE_SIZE: whole lots, rounded down, never above the other limits.
        pi_factor, pi_cap = _finite(inp.pi_lot_factor), _finite(inp.pi_max_lots)
        if pi_factor is not None or pi_cap is not None:
            base = min(limits.values())
            lots_pi = base
            if pi_factor is not None:
                lots_pi = max(int(math.floor(base * min(max(pi_factor, 0.0), 1.0) + 1e-9)), 0)
            if pi_cap is not None:
                lots_pi = min(lots_pi, max(int(math.floor(pi_cap)), 0))
            limits["portfolio_intel"] = lots_pi
            if lots_pi < base:
                flags.append("PI_SIZE_REDUCED")
                if lots_pi <= 0:
                    reasons.append("portfolio_intel_zero_lots")

        limiting = min(limits, key=lambda k: limits[k])
        final = limits[limiting]
        if final <= 0 and not (limiting in ("sector_exposure", "correlation", "portfolio_intel")
                               or (limiting == "daily_loss_room" and day_room <= 0)):
            reasons.append(f"zero_lots_by_{limiting}")
        # Low-capital mode (§18.5): not one whole lot fits the money -> report what is missing.
        short = [capital_shortfall(per, have) or 0.0
                 for have, per in ((avail_margin, margin_lot), (max_capital, cost_per_lot))
                 if _floor_lots(have, per) <= 0]
        if short and max_capital > 0:
            shortfall = round(max(short), 2)
            flags.append("LOW_CAPITAL")

        if gain is not None and gain > 0:
            target = round(premium + gain, 4)
            # Charges are for the lots actually sized (1 when sizing gave 0, for the report).
            bd = ev_breakdown(inp, premium, lot, sl_pts, gain, cfg, lots=final if final > 0 else 1)
            if bd is not None:
                ev, ev_source, p_win = bd["net_ev"], bd["source"], bd["p_win"]
                gross_ev, charges_total, charges_lot = bd["gross_ev"], bd["charges"], bd["charges_per_lot"]
            if ev is None or ev <= cfg.min_ev:
                reasons.append("expected_value_not_positive")

    approved = not reasons
    lots = final if approved else 0
    reward_risk = round(gain / sl_pts, 4) if gain and sl_pts else None

    return ICAREResult(
        status="APPROVED" if approved else "REJECTED",
        symbol=inp.symbol,
        side=inp.side,
        tradingsymbol=inp.tradingsymbol,
        strike=inp.strike,
        trade_quality=quality,
        quality_components=comps,
        risk_class=risk_class,
        allocation_pct=alloc_pct,
        max_capital=max_capital,
        premium=premium,
        lot_size=lot,
        stop_loss_premium=stop,
        target_premium=target,
        sl_points=sl_pts,
        sl_source=sl_source,
        icare_sl_points=icare_pts,
        expected_value=ev,
        ev_source=ev_source,
        win_probability=p_win,
        margin_per_lot=margin_lot,
        risk_per_lot=risk_per_lot,
        max_risk_allowed=max_risk,
        lots_by_margin=lots_margin,
        lots_by_risk=lots_risk,
        lots_by_capital=lots_capital,
        lots_by_portfolio=lots_portfolio,
        lots_by_liquidity=lots_liq,
        recommended_lots=lots,
        limiting_factor=limiting,
        margin_used=round(lots * (margin_lot or 0.0), 2),
        expected_max_loss=round(lots * (risk_per_lot or 0.0), 2),
        expected_reward=round(lots * (gain or 0.0) * (lot or 0.0), 2),
        reward_risk=reward_risk,
        reasons=reasons,
        flags=flags,
        gross_ev=gross_ev,
        charges=charges_total,
        charges_per_lot=charges_lot,
        lots_by_sector=lots_sector,
        lots_by_daily_loss=lots_daily,
        daily_loss_room=day_room,
        vol_risk_factor=vol_factor,
        vol_regime=regime,
        vol_regime_sources=regime_src,
        vol_multiplier=m_vol,
        time_multiplier=m_time,
        time_detail=time_detail,
        risk_factor=risk_factor,
        phase_multiplier=m_phase,
        hold_multiplier=m_hold,
        trade_risk_budget=risk_budget,
        price_risk_per_lot=price_risk,
        risk_charges_per_lot=risk_ch,
        risk_slippage_per_lot=risk_slip,
        cost_per_lot=cost_per_lot,
        lots_by_correlation=lots_corr,
        correlated_exposure=_finite(inp.correlated_exposure),
        reserved_capital=round(reserved_cap, 2),
        reserved_risk=round(reserved_risk, 2),
        capital_shortfall=shortfall,
        pi_risk_multiplier=pi_rm,
        lots_by_portfolio_intel=lots_pi,
        reserve_capital=round(reserve_cap, 2) if capital > 0 else None,
        deploy_budget=round(deploy_budget, 2) if capital > 0 else None,
        lots_by_deploy_budget=lots_deploy,
        score_alloc_capital=round(alloc_cap, 2) if alloc_cap is not None else None,
        lots_by_score_alloc=lots_alloc,
    )
