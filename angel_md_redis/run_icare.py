"""
run_icare.py
────────────
Modules 11 + 20 — ICARE Redis wiring (DECISION.md D9).

Consumes md:probability (which carries the SIE strike context) — or, with
RANK_MODE=active, md:ranking TAKE_TRADE emissions (rank_emit=1; the ranking
payload is the probability payload + rank_* fields, DECISION.md §6 R16) — and
md:tsl:reentry (Module 18 re-entry signals, same message shape), and reads:
  md:account:latest                  AccountSnapshot (run_account.py);
                                     missing / stale -> paper snapshot, flagged
                                     ACCOUNT_FALLBACK_PAPER, whose realized PnL is
                                     the WORSE of md:journal:daily:{IST date}.realized_pnl
                                     and a same-day stale snapshot's realized_pnl.
                                     Neither known: EXEC_MODE paper/shadow -> 0 (the
                                     journal is the ledger: no key = no close today);
                                     EXEC_MODE=live -> DAILY_PNL_UNKNOWN, every new
                                     trade rejected (daily_loss_unknown, fail closed)
  md:control:kill_switch             "1" -> every trade rejected (kill_switch_active)
  md:position:open:*                 open positions (sector exposure, symbols)
  md:liquidity:score:latest:{TSYM}   final_entry_size (lots) -> liquidity limit
  sectors.json                       optional underlying -> sector map
  md:tsl:block:{SYM}:{SIDE}          Module 18 block after two failed re-entries
  md:fo:ban                          NSE F&O ban-period stocks (run_fo_universe.py) -> fo_ban_period
  md:momentum:shortlist              momentum shortlist (run_momentum_scan.py). MOMENTUM_GATE_MODE:
                                     off | shadow (default: flag `momentum_shadow:<reason>`, no reject)
                                     | enforce (reject fresh entries not on it; re-entries exempt)
  md:exec:active                     trades the Order Executor is still entering
                                     (EXEC_MODE=paper|live): count as open exposure and
                                     RESERVE their approved margin + stop risk
                                     (md:exec:icare:{trade_id} copy of the approval) — spec §18.8
  md:vol:regime:latest               optional {"regime", "ts_ms"} market volatility regime (run_portfolio_intel)
  md:vix:latest                      optional {"vix"|"ltp", "ts_ms"} India VIX (both ignored when
                                     older than RISK_MARKET_VOL_MAX_AGE_SEC, default 900)
  md:candles:1d                      daily closes -> return correlation between underlyings
                                     (refreshed every RISK_CORR_REFRESH_SEC)
  md:correlation:matrix:latest       1-minute return correlation (run_correlation.py): fallback for a
                                     pair without enough daily history, only when fresh
                                     (RISK_CORR_INTRADAY_MAX_AGE_SEC) and with >= RISK_CORR_INTRADAY_MIN_SAMPLES
                                     bars; then the sector proxy. correlation_detail.sources = per pair
  md:portfolio:intel:latest          Portfolio Intelligence recommender + md:vol:regime:latest: the
                                     entry gate (app/portfolio_intel/gate.py, PI_GATE_MODE=enforce|shadow|off):
                                     REJECT / allow_new_entries=false block, WAIT holds, REDUCE_SIZE cuts
                                     lots, risk_multiplier folds into M_vol with min(). Missing / older than
                                     PI_GATE_MAX_AGE_SEC -> PORTFOLIO_INTEL_UNCHECKED (PI_GATE_ON_STALE=pass|block).
                                     Payload: pi_gate (JSON), pi_gate_action ALLOW|REDUCE|HOLD|BLOCK

Spec §18 sizing (app/risk_management.py): volatility-regime multiplier (LOW 0.8 / NORMAL 1.0 /
HIGH 0.7 / EXTREME 0 = block), time-to-expiry / theta multiplier, R_lot with charges + slippage
buffer, correlated-exposure cap, low-capital shortfall report. RISK_* env vars tune them.

Freshness: a consumed message older than ICARE_MAX_SIGNAL_AGE_SEC (default 60;
0 disables) by its stream id or its `signal_ts_ms` (whichever is EARLIER) is
ACKed and skipped (SKIP stale_signal). Every md:icare message carries
`signal_ts_ms` = that origin time; `ts_ms` stays the ICARE publish time.

Trade Structuring (app/trade_structuring.py, Expected Move brief):
  md:oi:underlying:latest:{SYM}      primary_support (CE) / primary_resistance (PE) -> smart SL =
                                     min(25 % premium, below / above the structure level) for the
                                     contract being sized (fallback strikes included). ICARE keeps
                                     the TIGHTER of that and its own EM stop (ICARE_STRUCTURE_SL=1),
                                     never under ICARE_MIN_SL_PCT. Payload: sl_source, icare_sl_points.
  Strike fallback: with TRADE_STRUCT_DELTA_HARD=1 an alternative outside |delta| 0.5..0.7 is
  never tried (same delta filter the primary strike passed in run_strike_select).
  Final trade plan (brief "Final Output"), one per decision:
    Stream : md:trade:plan          Key : md:trade:plan:latest:{SYMBOL}
    trade, strike, type, entry_price, stop_loss, sl_source, target_price (premium),
    underlying_target, trail_trigger / trail_pct (+ trailing_owner), position_size, lots, risk,
    expected_move_pct, direction, confidence, strike_tier, reasons

Emits the final execution report (no orders are placed anywhere):
  Stream : md:icare
  Key    : md:icare:latest:{SYMBOL}
  Key    : md:icare:origin:{TSYM}   (APPROVED only) the probability input, so
                                    Module 18 can re-score the contract for a re-entry
"""

from __future__ import annotations

import datetime as dt
import json
import math
import os
import time
from dataclasses import replace
from pathlib import Path
from typing import Dict, List, Optional

import redis

from app.adaptive_tsl import is_new_setup
from app.broker_account import paper_snapshot
from app.candle_io import read_last_candles_multi
from app.config import load_symbols
from app.correlation_risk import (
    CorrelationConfig, CorrelationModel, OpenExposure, correlated_exposure, intraday_pairs, log_returns,
)
from app.freshness import env_ms
from app.icare import ICAREConfig, ICAREInputs, ICAREResult, PortfolioState, evaluate, parse_mult_table
from app.trade_structuring import StructConfig, delta_in_band, smart_stop_loss, strike_tier
from app.risk_management import days_to_expiry, reservation_from_approval, risk_lot_from_env, vol_sizing_from_env
from app.logging_setup import setup_logger
from app.portfolio_intel.gate import GateResult, PIGateConfig, evaluate_gate
from app.momentum_scan import gate_reasons as momentum_gate_reasons
from app.order_executor.funds_guard import funds_snapshot_stale
from app.option_pricing import IST
from app.probability_engine import signal_is_stale, signal_origin_ms
from app.redis_store import ensure_group, load_json_dict

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

RANK_MODE = os.getenv("RANK_MODE", "shadow").strip().lower()
IN_STREAM = (
    os.getenv("STREAM_RANKING", "md:ranking") if RANK_MODE == "active"
    else os.getenv("STREAM_PROBABILITY", "md:probability")
)
REENTRY_STREAM = os.getenv("STREAM_TSL_REENTRY", "md:tsl:reentry")
OUT_RANKING_STREAM = os.getenv("STREAM_RANKING", "md:ranking")
ORIGIN_PREFIX = os.getenv("ICARE_ORIGIN_PREFIX", "md:icare:origin:")
ORIGIN_TTL_SEC = int(os.getenv("ICARE_ORIGIN_TTL_SEC", str(3 * 86400)))
BLOCK_PREFIX = os.getenv("TSL_BLOCK_PREFIX", "md:tsl:block:")
FO_BAN_KEY = os.getenv("FO_BAN_KEY", "md:fo:ban")
TSL_MODE = os.getenv("TSL_MODE", "shadow").strip().lower()
OUT_STREAM = os.getenv("STREAM_ICARE", "md:icare")
OUT_MAXLEN = int(os.getenv("STREAM_MAXLEN_ICARE", "200000"))
LATEST_KEY_PREFIX = os.getenv("ICARE_LATEST_PREFIX", "md:icare:latest:")
HEARTBEAT_KEY = os.getenv("ICARE_HEARTBEAT_KEY", "md:icare:heartbeat")
HEARTBEAT_TTL_SEC = int(os.getenv("ICARE_HEARTBEAT_TTL_SEC", "600"))

ACCOUNT_KEY = os.getenv("ACCOUNT_LATEST_KEY", "md:account:latest")
POSITION_OPEN_PREFIX = os.getenv("POSITION_OPEN_PREFIX", "md:position:open:")
LIQUIDITY_PREFIX = os.getenv("LIQUIDITY_SCORE_LATEST_PREFIX", "md:liquidity:score:latest:")
SECTORS_FILE = Path(os.getenv("SECTORS_FILE", str(Path(__file__).resolve().parent / "sectors.json")))
ACCOUNT_MAX_AGE_MS = int(os.getenv("ICARE_ACCOUNT_MAX_AGE_MS", "120000"))
TOTAL_CAPITAL = float(os.getenv("TOTAL_CAPITAL", "100000"))
EXEC_MODE = os.getenv("EXEC_MODE", "shadow").strip().lower()
EXEC_ACTIVE_KEY = os.getenv("EXEC_ACTIVE_KEY", "md:exec:active")
JOURNAL_DAILY_PREFIX = os.getenv("JOURNAL_DAILY_PREFIX", "md:journal:daily:")
KILL_SWITCH_KEY = os.getenv("KILL_SWITCH_KEY", "md:control:kill_switch")
MAX_SIGNAL_AGE_MS = env_ms("ICARE_MAX_SIGNAL_AGE_SEC", 60)

GROUP = os.getenv("ICARE_GROUP", "icare")
CONSUMER = os.getenv("ICARE_CONSUMER", "icare-1")

CFG = ICAREConfig(
    max_risk_per_trade=float(os.getenv("ICARE_MAX_RISK_PER_TRADE", "7500")),
    max_risk_pct=float(os.getenv("ICARE_MAX_RISK_PCT", "2.0")),
    max_lots_per_trade=int(os.getenv("ICARE_MAX_LOTS_PER_TRADE", "10")),
    max_open_trades=int(os.getenv("ICARE_MAX_OPEN_TRADES", "5")),
    max_margin_util_pct=float(os.getenv("ICARE_MAX_MARGIN_UTIL_PCT", "80")),
    daily_loss_limit_pct=float(os.getenv("ICARE_DAILY_LOSS_LIMIT_PCT", "2.0")),
    max_portfolio_risk_pct=float(os.getenv("ICARE_MAX_PORTFOLIO_RISK_PCT", "5.0")),
    max_sector_exposure_pct=float(os.getenv("ICARE_MAX_SECTOR_EXPOSURE_PCT", "30")),
    min_sl_pct=float(os.getenv("ICARE_MIN_SL_PCT", "10")),
    max_sl_pct=float(os.getenv("ICARE_MAX_SL_PCT", "30")),
    use_structure_sl=os.getenv("ICARE_STRUCTURE_SL", "1").strip() == "1",
    margin_buffer_pct=float(os.getenv("ICARE_MARGIN_BUFFER_PCT", "1.0")),
    min_ev=float(os.getenv("ICARE_MIN_EV", "0")),
    min_history_samples=int(os.getenv("PROB_MIN_HISTORICAL_SAMPLES", "30")),
    vol_risk_baseline_pct=float(os.getenv("ICARE_VOL_RISK_BASELINE_PCT", "0")),   # 0 = off
    vol_risk_min_factor=float(os.getenv("ICARE_VOL_RISK_MIN_FACTOR", "0.5")),
    vol_risk_max_factor=float(os.getenv("ICARE_VOL_RISK_MAX_FACTOR", "1.0")),    # >1 raises risk: opt-in
    vol_sizing=vol_sizing_from_env(),          # spec §18.7 regime / expiry multipliers (RISK_VOL_REGIME_SIZING=0 off)
    risk_lot=risk_lot_from_env(),              # spec §18.6 charges + slippage buffer in R_lot
    correlation=CorrelationConfig.from_env(),  # spec §18.8 correlated-exposure cap
    # spec §18.3 / §18.4 — same reserve / U_max env as run_capital_alloc; modes off | shadow | enforce
    deploy_mode=os.getenv("ICARE_DEPLOY_MODE", "shadow").strip().lower(),
    reserve_pct=float(os.getenv("CAPITAL_RESERVE_PCT", "20")),
    u_max_pct=float(os.getenv("CAPITAL_U_MAX_PCT", "80")),
    score_alloc_mode=os.getenv("ICARE_SCORE_ALLOC_MODE", "shadow").strip().lower(),
    # cut-only; empty = neutral. e.g. ICARE_PHASE_RISK_MULT="BREAKOUT:0.8"  ICARE_HOLD_RISK_MULT="120:0.75,240:0.5"
    phase_risk_mult=parse_mult_table(os.getenv("ICARE_PHASE_RISK_MULT", "")),
    hold_risk_mult=parse_mult_table(os.getenv("ICARE_HOLD_RISK_MULT", ""), numeric_keys=True),
)
CAPITAL_ALLOC_PREFIX = os.getenv("CAPITAL_ALLOC_LATEST_PREFIX", "md:capital:alloc:latest:")
SCORE_ALLOC_MAX_AGE_MS = env_ms("ICARE_SCORE_ALLOC_MAX_AGE_SEC", 300)

# Spec §18 market-wide volatility inputs (optional; missing / stale -> per-trade expected move only)
EXEC_ICARE_COPY_PREFIX = os.getenv("EXEC_ICARE_COPY_PREFIX", "md:exec:icare:")
VOL_REGIME_KEY = os.getenv("RISK_VOL_REGIME_KEY", "md:vol:regime:latest")   # {"regime": .., "ts_ms": ..} from run_portfolio_intel
VIX_KEY = os.getenv("RISK_VIX_KEY", "md:vix:latest")                        # {"vix"|"ltp"|"value": .., "ts_ms": ..}
STRUCT_CFG = StructConfig.from_env()
OI_UNDERLYING_PREFIX = os.getenv("OI_UNDERLYING_LATEST_PREFIX", "md:oi:underlying:latest:")
STRUCTURE_MAX_AGE_MS = env_ms("ICARE_STRUCTURE_MAX_AGE_SEC", 300)
PLAN_STREAM = os.getenv("STREAM_TRADE_PLAN", "md:trade:plan")
PLAN_LATEST_PREFIX = os.getenv("TRADE_PLAN_LATEST_PREFIX", "md:trade:plan:latest:")
PLAN_MAXLEN = int(os.getenv("STREAM_MAXLEN_TRADE_PLAN", "50000"))
TSL_OWNER = os.getenv("TRADE_PLAN_TRAILING_OWNER", "adaptive_tsl")
MARKET_VOL_MAX_AGE_MS = env_ms("RISK_MARKET_VOL_MAX_AGE_SEC", 900)
CANDLES_1D_STREAM = os.getenv("STREAM_CANDLES_1D", "md:candles:1d")
CORR_ENABLED = os.getenv("RISK_CORRELATION_ENABLED", "1") == "1"
CORR_REFRESH_MS = env_ms("RISK_CORR_REFRESH_SEC", 1800)
CORR_MATRIX_KEY = os.getenv("CORRELATION_MATRIX_KEY", "md:correlation:matrix:latest")   # run_correlation.py
PI_INTEL_KEY = os.getenv("PI_INTEL_KEY", "md:portfolio:intel:latest")                   # run_portfolio_intel.py
PI_GATE_CFG = PIGateConfig.from_env()
MOMENTUM_SHORTLIST_KEY = os.getenv("MOMENTUM_SHORTLIST_KEY", "md:momentum:shortlist")
MOMENTUM_GATE_MODE = os.getenv("MOMENTUM_GATE_MODE", "shadow").strip().lower()   # off | shadow | enforce
MOMENTUM_GATE_MAX_AGE_MS = env_ms("MOMENTUM_GATE_MAX_AGE_SEC", 180)

log = setup_logger("icare")


def _f(v) -> Optional[float]:
    """float, or None when missing / unparseable / NaN / inf."""
    try:
        if v is None or v == "":
            return None
        x = float(v)
    except Exception:
        return None
    return x if math.isfinite(x) else None


def load_sectors(path: Path = SECTORS_FILE) -> Dict[str, str]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    return {str(k).upper(): str(v) for k, v in data.items() if not str(k).startswith("_")}


def load_positions(r: redis.Redis, exec_mode: str = EXEC_MODE) -> List[dict]:
    out = []
    for key in r.scan_iter(match=f"{POSITION_OPEN_PREFIX}*", count=500):
        doc = load_json_dict(r, key)
        if doc:
            out.append(doc)
    if exec_mode in ("paper", "live"):
        # DECISION.md §7 E4: an approval still being executed is not a position yet,
        # but it must already block the same underlying and use an open-trade slot.
        # Spec §18.8: it also RESERVES its approved margin and stop risk (from the executor's
        # copy of the ICARE approval), so the same funds are never allocated twice.
        for tid, sym in (r.hgetall(EXEC_ACTIVE_KEY) or {}).items():
            out.append(executing_entry(tid, sym, load_json_dict(r, f"{EXEC_ICARE_COPY_PREFIX}{tid}")))
    return out


def executing_entry(tid: str, sym: str, approval: dict) -> dict:
    """md:exec:active entry -> position-like dict carrying its reservation (0 when the copy is missing)."""
    res = reservation_from_approval(tid, approval or {})
    return {"symbol": sym, "trade_id": tid, "executing": 1, "side": (res.side if res else ""),
            "entry_premium": res.premium if res else 0, "qty": res.qty if res else 0,
            "reserve_capital": res.capital if res else 0.0, "reserve_risk": res.risk if res else 0.0}


def ist_date(ms: int) -> str:
    return dt.datetime.fromtimestamp(ms / 1000.0, IST).date().isoformat()


def load_journal_daily(r: redis.Redis, now_ms: int) -> Optional[dict]:
    """md:journal:daily:{IST date} (run_trade_journal / run_account), or None when absent."""
    raw = r.get(f"{JOURNAL_DAILY_PREFIX}{ist_date(now_ms)}")
    if not raw:
        return None
    try:
        doc = json.loads(raw)
    except Exception:
        return None
    return doc if isinstance(doc, dict) else None


def fallback_realized_pnl(
    account: dict, journal_daily: Optional[dict], now_ms: int, exec_mode: str = EXEC_MODE,
) -> tuple[Optional[float], str]:
    """
    Today's realized PnL when md:account:latest is missing / stale:
    the WORSE (lower) of the journal daily record and a same-IST-day stale
    snapshot's realized_pnl. Neither known: 0 in paper / shadow mode (the
    journal is the ledger and writes the key on the first close of the day),
    None in live mode (broker PnL unknown -> the caller fails closed).
    """
    found = []
    if journal_daily is not None:
        v = _f(journal_daily.get("realized_pnl"))
        if v is not None:
            found.append((v, "journal"))
    ts = int(_f((account or {}).get("ts_ms")) or 0)
    if account and ts > 0 and ist_date(ts) == ist_date(now_ms):
        v = _f(account.get("realized_pnl"))
        if v is not None:
            found.append((v, "stale_account"))
    if found:
        return min(found)
    if exec_mode == "live":
        return None, "unknown"
    return 0.0, "paper_no_close_today"


def portfolio_state(
    account: dict, positions: List[dict], sectors: Dict[str, str], now_ms: int,
    journal_daily: Optional[dict] = None, exec_mode: str = EXEC_MODE, kill_switch: bool = False,
) -> tuple[PortfolioState, List[str]]:
    flags: List[str] = []
    known = True
    # spec §18.9: a live account must come from a verified broker snapshot (not stale / errored /
    # the paper-ledger fallback) — otherwise no approval on made-up capital (account_stale)
    verified = not (exec_mode == "live" and funds_snapshot_stale(account, now_ms, ACCOUNT_MAX_AGE_MS, live=True))
    if not verified:
        flags.append("ACCOUNT_UNVERIFIED")
    ts = int(_f(account.get("ts_ms")) or 0) if account else 0
    if not account or now_ms - ts > ACCOUNT_MAX_AGE_MS:
        flags.append("ACCOUNT_FALLBACK_PAPER")
        realized, source = fallback_realized_pnl(account, journal_daily, now_ms, exec_mode)
        if realized is None:
            known = False
            flags.append("DAILY_PNL_UNKNOWN")
        else:
            flags.append(f"REALIZED_PNL_FROM_{source.upper()}")
        # executing entries are reservations (PortfolioState.reserved_*), not ledger positions
        held = [p for p in positions if not p.get("executing")]
        account = paper_snapshot(TOTAL_CAPITAL, held, realized or 0.0, now_ms).to_dict()
    if kill_switch:
        flags.append("KILL_SWITCH")
    exposure: Dict[str, float] = {}
    for p in positions:
        sec = sectors.get(str(p.get("symbol") or "").upper())
        if sec:
            exposure[sec] = exposure.get(sec, 0.0) + (_f(p.get("entry_premium")) or 0.0) * (_f(p.get("qty")) or 0.0)
    return PortfolioState(
        total_capital=_f(account.get("total_capital")) or 0.0,
        available_margin=_f(account.get("available_margin")) or 0.0,
        margin_utilization_pct=_f(account.get("margin_utilization_pct")) or 0.0,
        day_pnl=_f(account.get("day_pnl")) or 0.0,
        open_positions=int(_f(account.get("open_positions")) or 0) + sum(1 for p in positions if p.get("executing")),
        open_risk=_f(account.get("open_risk")) or 0.0,
        sector_exposure=exposure,
        open_symbols=frozenset(str(p.get("symbol") or "").upper() for p in positions),
        day_pnl_known=known,
        kill_switch=kill_switch,
        reserved_capital=round(sum(_f(p.get("reserve_capital")) or 0.0 for p in positions if p.get("executing")), 2),
        reserved_risk=round(sum(_f(p.get("reserve_risk")) or 0.0 for p in positions if p.get("executing")), 2),
        account_verified=verified,
    ), flags


def kill_switch_on(r: redis.Redis) -> bool:
    """md:control:kill_switch == "1" (same format as run_order_executor / run_trade_ranking)."""
    return str(r.get(KILL_SWITCH_KEY) or "").strip() == "1"


def load_portfolio(r: redis.Redis, sectors: Dict[str, str], now_ms: int) -> tuple[PortfolioState, List[str], List[dict]]:
    positions = load_positions(r)
    pf, flags = portfolio_state(load_json_dict(r, ACCOUNT_KEY), positions, sectors, now_ms,
                                journal_daily=load_journal_daily(r, now_ms), kill_switch=kill_switch_on(r))
    return pf, flags, positions


def liquidity_max_lots(liq: dict) -> Optional[float]:
    if str(liq.get("size_unit") or "").lower() != "lots":
        return None
    return _f(liq.get("final_entry_size"))


def is_reentry(prob: dict) -> bool:
    return str(prob.get("reentry") or "") == "1"


def reentry_shadow(prob: dict, mode: str = TSL_MODE) -> bool:
    """A re-entry trades only when both the engine and ICARE run TSL_MODE=active."""
    return is_reentry(prob) and not (mode == "active" and str(prob.get("tsl_mode") or "") == "active")


def accept_message(stream: str, fields: dict) -> bool:
    """md:ranking carries every decision change; ICARE sizes only the TAKE_TRADE emissions."""
    if stream == OUT_RANKING_STREAM:
        return str(fields.get("rank_emit") or "") == "1" and str(fields.get("rank_decision") or "") == "TAKE_TRADE"
    return True


def expected_move_pct(prob: dict) -> Optional[float]:
    """|expected_move| / spot x 100 (Module 17 volatility proxy), None when either is missing."""
    em, spot = _f(prob.get("expected_move")), _f(prob.get("spot"))
    if em is None or not spot or spot <= 0:
        return None
    return abs(em) / spot * 100.0


def _fresh_doc(raw, now_ms: int, max_age_ms: int = MARKET_VOL_MAX_AGE_MS) -> Optional[dict]:
    """The JSON object when its ts_ms is within max_age_ms; None when missing / not JSON / no ts_ms / stale."""
    if raw in (None, ""):
        return None
    try:
        doc = json.loads(raw)
    except Exception:
        doc = raw
    if not isinstance(doc, dict):
        return None
    ts = int(_f(doc.get("ts_ms")) or 0)
    if ts <= 0 or (max_age_ms > 0 and now_ms - ts > max_age_ms):
        return None
    return doc


def market_vol(r: redis.Redis, now_ms: int) -> dict:
    """{"vol_regime": label or "", "vix": float or None} from fresh market-wide keys."""
    out = {"vol_regime": "", "vix": None}
    reg = _fresh_doc(r.get(VOL_REGIME_KEY), now_ms)
    if reg:
        out["vol_regime"] = str(reg.get("regime") or reg.get("vol_regime") or "")
        out["vix"] = _f(reg.get("vix"))
    vix = _fresh_doc(r.get(VIX_KEY), now_ms)
    if vix and out["vix"] is None:
        out["vix"] = _f(vix.get("vix")) or _f(vix.get("ltp")) or _f(vix.get("value"))
    return out


class CorrelationCache:
    """
    Daily-close log returns per underlying from md:candles:1d, refreshed every RISK_CORR_REFRESH_SEC.
    Any read failure keeps the previous (or empty) returns: the model then falls back to sectors.
    """

    def __init__(self, sectors: Dict[str, str], cfg: CorrelationConfig = CFG.correlation):
        self.sectors, self.cfg = sectors, cfg
        self.returns: Dict[str, Dict[int, float]] = {}
        self.model = CorrelationModel({}, sectors, cfg)
        self.loaded_ms = 0
        self.symbols: frozenset = frozenset()

    def get(self, r: redis.Redis, symbols, now_ms: int) -> CorrelationModel:
        want = frozenset(s.upper() for s in symbols if s)
        if want and (not want <= self.symbols or now_ms - self.loaded_ms > CORR_REFRESH_MS):
            try:
                bars = read_last_candles_multi(r, CANDLES_1D_STREAM, sorted(want | self.symbols),
                                               self.cfg.lookback + 1, max_scan=200_000)
                self.returns = {s: log_returns([(c.ts_ms, c.c) for c in cs]) for s, cs in bars.items()}
                self.symbols = want | self.symbols
            except Exception as e:      # degrade to intraday / sector proxy, never block on history
                log.warning("CORRELATION daily history unavailable (%s): intraday / sector proxy only", e)
                self.returns = {}
            self.loaded_ms = now_ms
        # The 1-minute matrix is re-read every call (one small key) and used only when fresh.
        self.model = CorrelationModel(self.returns, self.sectors, self.cfg,
                                      intraday=intraday_pairs(load_json_dict(r, CORR_MATRIX_KEY), now_ms, self.cfg))
        return self.model


def correlation_for(symbol: str, side: str, positions: List[dict], model: Optional[CorrelationModel]):
    """(correlated premium, detail) for the candidate vs open + executing positions; (None, {}) when disabled."""
    if model is None:
        return None, {}
    book = [OpenExposure(str(p.get("symbol") or ""), str(p.get("side") or ""),
                         (_f(p.get("entry_premium")) or 0.0) * (_f(p.get("qty")) or 0.0)) for p in positions]
    ce = correlated_exposure(symbol, side, book, model)
    return ce.exposure, {"contributors": ce.contributors, "unknown": ce.unknown, "sources": ce.sources}


def pi_gate(r: redis.Redis, symbol: str, side: str, tradingsymbol: str, now_ms: int,
            cfg: Optional[PIGateConfig] = None) -> GateResult:
    """Portfolio Intelligence entry gate for one new entry (nothing read when PI_GATE_MODE=off)."""
    cfg = cfg or PI_GATE_CFG
    if cfg.mode == "off":
        return evaluate_gate(None, None, symbol, side, tradingsymbol, now_ms, cfg)
    return evaluate_gate(load_json_dict(r, PI_INTEL_KEY) or None, load_json_dict(r, VOL_REGIME_KEY) or None,
                         symbol, side, tradingsymbol, now_ms, cfg)


def momentum_gate(r: redis.Redis, prob: dict, now_ms: int, mode: str = MOMENTUM_GATE_MODE,
                  max_age_ms: int = MOMENTUM_GATE_MAX_AGE_MS) -> tuple[List[str], List[str]]:
    """(block_reasons, flags). Block reasons only in enforce mode; shadow mode only flags."""
    if mode not in ("shadow", "enforce") or is_reentry(prob):
        return [], []
    reasons = momentum_gate_reasons(load_json_dict(r, MOMENTUM_SHORTLIST_KEY) or None,
                                    str(prob.get("symbol") or ""), str(prob.get("side") or ""),
                                    now_ms, ist_today(now_ms), max_age_ms)
    if mode == "enforce":
        return reasons, []
    return [], [f"momentum_shadow:{c}" for c in reasons]


def score_alloc(doc: Optional[dict], side: str, now_ms: int,
                max_age_ms: int = SCORE_ALLOC_MAX_AGE_MS) -> dict:
    """ICAREInputs fields from md:capital:alloc:latest:{SYM}: the score weight W_i only."""
    if not doc or now_ms - int(_f(doc.get("ts_ms")) or 0) > max_age_ms or _f(doc.get("weight")) is None:
        return {"score_alloc_reason": "unavailable"}
    if str(doc.get("side") or "").upper() != side.upper():
        return {"score_alloc_reason": "side_mismatch"}
    return {"score_alloc_weight": _f(doc.get("weight")),
            "score_alloc_min_lot": str(doc.get("binding_limit") or "") == "min_affordable_lot"}


def build_inputs(
    prob: dict, liq: dict, sectors: Dict[str, str], blocked: bool = False, fo_banned: bool = False,
    market: Optional[dict] = None, now_ms: Optional[int] = None, correlated: Optional[float] = None,
    gate: Optional[GateResult] = None, momentum_block: Optional[List[str]] = None,
    alloc: Optional[dict] = None,
) -> ICAREInputs:
    sym = str(prob.get("symbol") or "").upper()
    em_conflict = str(prob.get("em_conflict") or "") == "1"
    em_conf = _f(prob.get("em_confidence"))
    try:
        prob_rejects = json.loads(prob.get("reject_reasons") or "[]")
    except Exception:
        prob_rejects = []
    return ICAREInputs(
        symbol=sym,
        side=str(prob.get("side") or ""),
        tradingsymbol=str(prob.get("tradingsymbol") or ""),
        strike=_f(prob.get("strike")) or 0.0,
        premium=_f(prob.get("premium")),
        lot_size=_f(prob.get("lot_size")),
        probability=_f(prob.get("probability")),
        probability_decision=str(prob.get("decision") or ""),
        probability_reject_reasons=prob_rejects,
        trend=_f(prob.get("p_confluence")),
        expected_move_score=0.0 if em_conflict else em_conf,
        strike_score=_f(prob.get("strike_score")),
        liquidity=_f(prob.get("liquidity_score")),
        greeks=_f(prob.get("greeks_score")),
        bidask=_f(prob.get("execution_quality")),
        projected_gain=_f(prob.get("projected_premium_gain")),
        adverse_change=_f(prob.get("projected_premium_change_adverse")),
        history_samples=int(_f(prob.get("history_samples")) or 0),
        history_win_rate=_f(prob.get("history_win_rate")),
        history_avg_win_pct=_f(prob.get("history_avg_win_pct")),
        history_avg_loss_pct=_f(prob.get("history_avg_loss_pct")),
        liquidity_max_lots=liquidity_max_lots(liq),
        sector=sectors.get(sym, ""),
        reentry_max_lots=_f(prob.get("max_lots")) if is_reentry(prob) else None,   # "0" caps at 0 lots
        reentry_shadow=reentry_shadow(prob),
        blocked=blocked,
        fo_banned=fo_banned,
        rank_conditional=str(prob.get("rank_confidence") or "") == "CONDITIONAL",
        expected_move_pct=expected_move_pct(prob),
        vol_regime=str(prob.get("vol_regime") or (market or {}).get("vol_regime") or ""),
        vix=_f(prob.get("vix")) if _f(prob.get("vix")) is not None else (market or {}).get("vix"),
        days_to_expiry=(days_to_expiry(str(prob.get("expiry") or ""), ist_today(now_ms))
                        if now_ms is not None else None),
        theta_per_day=_f(prob.get("theta_per_day")),
        spread_pct=_f(prob.get("spread_pct")),
        correlated_exposure=correlated,
        momentum_block_reasons=list(momentum_block or []),
        market_phase=str(prob.get("market_phase") or ""),
        hold_minutes=_f(prob.get("hold_minutes")),
        **(alloc or {}),
        **pi_inputs(gate),
    )


def pi_inputs(gate: Optional[GateResult]) -> dict:
    """ICAREInputs fields from the gate; empty (no effect) unless it is enforced."""
    if gate is None or not gate.enforced:
        return {}
    return {"pi_block_reasons": list(gate.block_reasons), "pi_risk_multiplier": gate.risk_multiplier,
            "pi_lot_factor": gate.lot_factor, "pi_max_lots": gate.max_lots}


def ist_today(now_ms: int) -> dt.date:
    return dt.datetime.fromtimestamp(now_ms / 1000.0, IST).date()


def build_payload(
    res: ICAREResult, prob: dict, pf: PortfolioState, flags: List[str], now_ms: int,
    signal_ts_ms: Optional[int] = None,
) -> Dict[str, str]:
    """`ts_ms` = ICARE publish time; `signal_ts_ms` = origin of the consumed signal (signal_origin_ms)."""
    d = res.to_dict()
    payload: Dict[str, str] = {"ts_ms": str(now_ms)}
    if signal_ts_ms is None:
        signal_ts_ms = signal_origin_ms(None, prob)
    payload["signal_ts_ms"] = "" if signal_ts_ms is None else str(int(signal_ts_ms))
    for k, v in d.items():
        if isinstance(v, (list, dict)):
            payload[k] = json.dumps(v, separators=(",", ":"))
        else:
            payload[k] = "" if v is None else str(v)
    payload["flags"] = json.dumps(res.flags + flags)
    payload["execution_status"] = res.status
    payload["available_margin"] = str(pf.available_margin)
    payload["total_capital"] = str(pf.total_capital)
    for k in ("probability", "grade", "decision", "spot", "expiry", "token", "exchange", "market_phase",
              "expected_move", "em_direction", "delta", "theta_per_day", "gamma", "iv", "liquidity_score",
              "spread_pct", "strike_score", "hold_minutes", "entry_signal", "entry_bar_ts_ms",
              "reentry", "chain_id", "parent_trade_id", "reentry_no",
              "trade_score", "rank", "rank_decision", "rank_confidence", "rank_mode", "rank_components",
              "rank_candidate_id",
              "regime", "bucket_key", "bucket_key_ext", "hist_score", "learning_bucket"):
        payload.setdefault(k, str(prob.get(k) or ""))
    payload["risk_taken"] = payload["expected_max_loss"]
    return payload


# ── Strike fallback (SIE brief: "choose the highest-ranked strike that also
# satisfies your risk constraints") ─────────────────────────────────────
STRIKE_FALLBACK = os.getenv("ICARE_STRIKE_FALLBACK", "1") == "1"
STRIKE_FALLBACK_MAX = int(os.getenv("ICARE_STRIKE_FALLBACK_MAX", "2"))   # try SIE ranks #2 and #3
# Only rejections caused by THIS strike (its price / per-lot risk / book depth /
# EV) are retried on the next strike. Anything about the setup or the account
# (probability, kill switch, daily loss, open trades, F&O ban, sector, PI gate,
# momentum, ...) is final: a different strike would not change it.
STRIKE_SPECIFIC_REJECTS = frozenset({
    "zero_lots_by_margin", "zero_lots_by_risk", "zero_lots_by_capital_allocation",
    "zero_lots_by_liquidity", "zero_lots_by_portfolio", "zero_lots_by_daily_loss_room",
    "no_premium", "no_projected_gain", "expected_value_not_positive", "trade_quality_below_70",
    # money/risk caps measured in lots of THIS strike: a cheaper strike may still fit
    # (if the bucket is really full, the next strike fails the same way and we stop).
    "sector_exposure_exceeded", "correlated_exposure_exceeded",
})
# SIE `top` row -> md:probability field names (the strike-specific part of the message).
_TOP_FIELD_MAP = {
    "tradingsymbol": "tradingsymbol", "token": "token", "strike": "strike", "strike_score": "strike_score",
    "greeks_score": "greeks_score", "execution_quality": "execution_quality", "premium": "premium",
    "delta": "delta", "gamma": "gamma", "theta_per_day": "theta_per_day", "vega_per_point": "vega_per_point",
    "iv": "iv", "greeks_source": "greeks_source", "theta_risk_pct": "theta_risk_pct",
    "liquidity_score": "liquidity_score", "liquidity_band": "liquidity_band", "spread_pct": "spread_pct",
    "lot_size": "lot_size", "bucket_key": "bucket_key", "bucket_key_ext": "bucket_key_ext",
    "hist_score": "hist_score", "learning_bucket": "learning_bucket",
}
_PROJ_FIELD_MAP = {
    "premium": "projected_premium", "premium_gain": "projected_premium_gain",
    "premium_gain_iv_down": "projected_premium_gain_iv_down", "delta": "projected_delta",
    "premium_change_adverse": "projected_premium_change_adverse",
}


def fallback_retryable(reasons: List[str]) -> bool:
    """True when every reject reason is about the strike itself (so another strike may pass)."""
    return bool(reasons) and all(r in STRIKE_SPECIFIC_REJECTS for r in reasons)


def strike_alternatives(fields: dict, max_alts: int = STRIKE_FALLBACK_MAX) -> List[dict]:
    """Copies of the message re-pointed at SIE's next-ranked OK strikes (#2, #3, ...).
    Setup-level fields (probability, EM, trend, ranking) are kept: they describe the
    signal, not the strike. Re-entries are never re-pointed (they target one contract)."""
    if max_alts <= 0 or is_reentry(fields):
        return []
    try:
        top = json.loads(fields.get("top") or "[]")
    except Exception:
        return []
    first = str(fields.get("tradingsymbol") or "")
    out: List[dict] = []
    for row in top if isinstance(top, list) else []:
        if not isinstance(row, dict) or row.get("status", "OK") != "OK":
            continue
        tsym = str(row.get("tradingsymbol") or "")
        if not tsym or tsym == first:
            continue
        alt = dict(fields)
        for src, dst in _TOP_FIELD_MAP.items():
            v = row.get(src)
            alt[dst] = "" if v is None else str(v)
        proj = row.get("projection") or {}
        for src, dst in _PROJ_FIELD_MAP.items():
            v = proj.get(src) if isinstance(proj, dict) else None
            alt[dst] = "" if v is None else str(v)
        alt["strike_rank"] = str(row.get("rank") or len(out) + 2)
        alt["fallback_from"] = first
        out.append(alt)
        if len(out) >= max_alts:
            break
    return out


def structure_level(oi_doc: Optional[dict], side: str) -> Optional[float]:
    """Support below spot for a CE, resistance above spot for a PE (OI walls)."""
    if not oi_doc:
        return None
    return _f(oi_doc.get("primary_support" if (side or "").upper() == "CE" else "primary_resistance"))


def structure_stop(msg: dict, oi_doc: Optional[dict], cfg: StructConfig = STRUCT_CFG) -> tuple:
    """(smart SL premium, source) for the contract in `msg`; (None, "") without a premium."""
    prem = _f(msg.get("premium"))
    if not prem or prem <= 0:
        return None, ""
    side = str(msg.get("side") or "").upper()
    return smart_stop_loss(prem, side, _f(msg.get("spot")), _f(msg.get("delta")),
                           structure_level(oi_doc, side), cfg)


def delta_ok(msg: dict, cfg: StructConfig = STRUCT_CFG) -> bool:
    return (not cfg.delta_hard) or delta_in_band(msg.get("delta"), cfg)


def trade_plan(res: ICAREResult, msg: dict, payload: Dict[str, str], now_ms: int,
               cfg: StructConfig = STRUCT_CFG) -> Dict[str, str]:
    """The brief's single "Final Output" record: prediction + structure + size in one place."""
    def s(v):
        return "" if v is None else str(v)
    spot, em = _f(msg.get("spot")), _f(msg.get("expected_move"))
    if em is not None:
        # expected_move is unsigned points (Module 8 final_expected_move): sign by the trade side
        em = abs(em) * (-1.0 if (res.side or "").upper() == "PE" else 1.0)
    em_pct = (em / spot) if (em is not None and spot) else None
    prem = res.premium
    lots = res.recommended_lots if res.status == "APPROVED" else 0
    return {
        "ts_ms": str(now_ms), "signal_ts_ms": payload.get("signal_ts_ms", ""),
        "trade": "1" if res.status == "APPROVED" else "0",
        "symbol": res.symbol, "tradingsymbol": res.tradingsymbol, "strike": s(res.strike), "type": res.side,
        "expiry": str(msg.get("expiry") or ""),
        "entry_price": s(prem), "stop_loss": s(res.stop_loss_premium), "sl_source": res.sl_source,
        "sl_pct": s(round(res.sl_points / prem * 100.0, 2) if (res.sl_points and prem) else None),
        "target_price": s(res.target_premium),
        "underlying_target": s(round(spot + em, 2) if (spot and em is not None) else None),
        "trail_trigger": s(round(prem * (1.0 + cfg.trail_trigger_pct / 100.0), 2) if prem else None),
        "trail_pct": s(cfg.trail_pct), "trailing_owner": TSL_OWNER,
        "lots": str(lots), "position_size": s(lots * res.lot_size if res.lot_size else 0),
        "risk": s(res.expected_max_loss if lots else 0),
        "expected_move_pct": s(None if em_pct is None else round(em_pct, 6)),
        "direction": str(msg.get("em_direction") or ""),
        "confidence": str(msg.get("em_confidence") or ""),
        "strike_tier": strike_tier(None if em_pct is None else abs(em_pct) * 100.0, cfg),
        "delta": str(msg.get("delta") or ""),
        "reasons": json.dumps(list(res.reasons)),
    }


def block_active(r: redis.Redis, sym: str, side: str, fields: dict, now_ms: int) -> bool:
    """Module 18 block after two failed re-entries. It also ends on a completely new setup
    (a fresh entry on a different pivot level, after the block): the block is then removed."""
    key = f"{BLOCK_PREFIX}{sym}:{side}"
    raw = r.get(key)
    if raw is None:
        return False
    try:
        doc = json.loads(raw)
    except Exception:
        doc = {}
    ok, why = is_new_setup(doc if isinstance(doc, dict) else {}, fields, now_ms)
    if ok:
        r.delete(key)
        log.info("UNBLOCK_NEW_SETUP symbol=%s side=%s %s chain=%s", sym, side, why, doc.get("chain_id"))
        return False
    return True


def handle_message(
    r: redis.Redis, stream: str, msg_id, fields: dict, symbols: set, sectors: Dict[str, str], now_ms: int,
    max_signal_age_ms: int = MAX_SIGNAL_AGE_MS, corr: Optional[CorrelationCache] = None,
) -> Optional[Dict[str, str]]:
    """Size one md:probability / md:ranking / md:tsl:reentry message; None when skipped (caller ACKs)."""
    sym = str(fields.get("symbol") or "").strip().upper()
    if not sym or sym not in symbols or not accept_message(stream, fields):
        return None
    origin = signal_origin_ms(msg_id, fields)
    if signal_is_stale(origin, now_ms, max_signal_age_ms):
        log.info("SKIP stale_signal stream=%s id=%s symbol=%s tsym=%s age_ms=%s max_ms=%s", stream, msg_id, sym,
                 fields.get("tradingsymbol"), None if origin is None else now_ms - origin, max_signal_age_ms)
        return None

    pf, base_flags, positions = load_portfolio(r, sectors, now_ms)
    blocked = block_active(r, sym, str(fields.get("side") or "").upper(), fields, now_ms)
    fo_banned = bool(r.sismember(FO_BAN_KEY, sym))
    model = None
    if corr is not None:
        held = [str(p.get("symbol") or "") for p in positions]
        model = corr.get(r, [sym] + held, now_ms) if held else CorrelationModel({}, sectors, CFG.correlation)
    correlated, corr_detail = correlation_for(sym, str(fields.get("side") or ""), positions, model)

    oi_doc = _fresh_doc(r.get(f"{OI_UNDERLYING_PREFIX}{sym}"), now_ms, STRUCTURE_MAX_AGE_MS)

    def _evaluate(msg: dict):
        t = str(msg.get("tradingsymbol") or "")
        s_stop, s_src = structure_stop(msg, oi_doc)
        g = pi_gate(r, sym, str(msg.get("side") or "").upper(), t, now_ms)
        mb, mf = momentum_gate(r, msg, now_ms)
        i = build_inputs(msg, load_json_dict(r, f"{LIQUIDITY_PREFIX}{t}"), sectors, blocked, fo_banned,
                         market=market_vol(r, now_ms), now_ms=now_ms, correlated=correlated, gate=g,
                         momentum_block=mb,
                         alloc=score_alloc(load_json_dict(r, f"{CAPITAL_ALLOC_PREFIX}{sym}") or None,
                                           str(msg.get("side") or ""), now_ms))
        i = replace(i, structure_stop=s_stop, structure_sl_source=s_src)
        log.debug("LOGIC_IN symbol=%s inputs=%s portfolio=%s", sym, i, pf)
        return evaluate(i, pf, CFG), g, mf

    res, gate, mom_flags = _evaluate(fields)
    tried: List[dict] = []
    if STRIKE_FALLBACK and res.status != "APPROVED" and fallback_retryable(list(res.reasons)):
        for alt in strike_alternatives(fields):
            if not delta_ok(alt):
                log.info("STRIKE_FALLBACK_SKIP symbol=%s alt=%s delta=%s outside band %s",
                         sym, alt.get("tradingsymbol"), alt.get("delta"), STRUCT_CFG.delta_band)
                continue
            # record the strike that just failed, then try the next-ranked one
            tried.append({"tradingsymbol": res.tradingsymbol, "reasons": list(res.reasons)})
            a_res, a_gate, a_mf = _evaluate(alt)
            log.info("STRIKE_FALLBACK symbol=%s from=%s to=%s(rank %s) status=%s reasons=%s",
                     sym, alt["fallback_from"], alt["tradingsymbol"], alt["strike_rank"], a_res.status,
                     a_res.reasons)
            res, gate, mom_flags, fields = a_res, a_gate, a_mf, alt
            if res.status == "APPROVED" or not fallback_retryable(list(res.reasons)):
                break
    tsym = str(fields.get("tradingsymbol") or "")
    flags = base_flags + gate.flags + mom_flags + (["STRIKE_FALLBACK"] if tried else [])
    payload = build_payload(res, fields, pf, flags, now_ms, signal_ts_ms=origin)
    payload["strike_rank"] = str(fields.get("strike_rank") or "1")
    if tried:
        payload["fallback_from"] = str(fields.get("fallback_from") or "")
        payload["fallback_tried"] = json.dumps(tried, separators=(",", ":"))
    if corr_detail:
        payload["correlation_detail"] = json.dumps(corr_detail, separators=(",", ":"))
    if gate.mode != "off":
        payload["pi_gate"] = json.dumps(gate.to_dict(), separators=(",", ":"))
        payload["pi_gate_action"] = gate.action
    log.info(
        "LOGIC reentry=%s symbol=%s tsym=%s status=%s quality=%s class=%s ev=%s(%s gross=%s charges=%s) lots=%s "
        "[margin=%s risk=%s capital=%s portfolio=%s liq=%s sector=%s daily=%s] limit=%s reasons=%s flags=%s "
        "signal_age_ms=%s pi_gate=%s/%s(%s)",
        fields.get("reentry_no") if is_reentry(fields) else "0",
        sym, tsym, res.status, res.trade_quality, res.risk_class, res.expected_value, res.ev_source,
        res.gross_ev, res.charges, res.recommended_lots, res.lots_by_margin, res.lots_by_risk, res.lots_by_capital,
        res.lots_by_portfolio, res.lots_by_liquidity, res.lots_by_sector, res.lots_by_daily_loss,
        res.limiting_factor, res.reasons, res.flags + flags, None if origin is None else now_ms - origin,
        gate.mode, gate.action, gate.decision,
    )
    if res.status == "APPROVED":
        # Written before the md:icare message, so the journal never opens a
        # position whose origin Module 18 cannot find. signal_ts_ms is dropped:
        # a later re-entry is a NEW signal and must not inherit this origin time.
        origin_doc = {k: v for k, v in fields.items() if k != "signal_ts_ms"}
        r.set(f"{ORIGIN_PREFIX}{tsym}", json.dumps(origin_doc, separators=(",", ":")), ex=ORIGIN_TTL_SEC)
    r.xadd(OUT_STREAM, payload, maxlen=OUT_MAXLEN, approximate=True)
    r.set(f"{LATEST_KEY_PREFIX}{sym}", json.dumps(payload, separators=(",", ":")), ex=3600)
    plan = trade_plan(res, fields, payload, now_ms)
    r.xadd(PLAN_STREAM, plan, maxlen=PLAN_MAXLEN, approximate=True)
    r.set(f"{PLAN_LATEST_PREFIX}{sym}", json.dumps(plan, separators=(",", ":")), ex=3600)
    return payload


def main():
    symbols = set(load_symbols())
    sectors = load_sectors()
    r = redis.from_url(REDIS_URL, decode_responses=True)
    ensure_group(r, IN_STREAM, GROUP)
    ensure_group(r, REENTRY_STREAM, GROUP)
    log.info("START reading %s + %s, writing %s (cfg=%s sectors=%d symbols=%d tsl_mode=%s rank_mode=%s "
             "max_signal_age_ms=%s)", IN_STREAM, REENTRY_STREAM, OUT_STREAM, CFG, len(sectors), len(symbols),
             TSL_MODE, RANK_MODE, MAX_SIGNAL_AGE_MS)
    corr = CorrelationCache(sectors) if CORR_ENABLED else None

    while True:
        # Liveness for the circuit breaker (CB_RISK_HEARTBEAT_KEY): written every loop, idle or not,
        # so "Risk Management not responding" is detectable (spec 17 §2.5).
        r.set(HEARTBEAT_KEY, json.dumps({"ts_ms": int(time.time() * 1000), "worker": "icare"}),
              ex=HEARTBEAT_TTL_SEC)
        resp = r.xreadgroup(groupname=GROUP, consumername=CONSUMER,
                            streams={IN_STREAM: ">", REENTRY_STREAM: ">"}, count=500, block=2000)
        if not resp:
            continue

        for stream, msgs in resp:
            ack_ids = []
            for msg_id, fields in msgs:
                ack_ids.append(msg_id)
                handle_message(r, stream, msg_id, fields, symbols, sectors, int(time.time() * 1000), corr=corr)
            if ack_ids:
                r.xack(stream, GROUP, *ack_ids)


if __name__ == "__main__":
    main()
