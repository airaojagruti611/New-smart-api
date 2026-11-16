"""
Portfolio Intelligence entry gate — enforces md:portfolio:intel:latest (recommender) and
md:vol:regime:latest (volatility regime) on NEW entries. Pure, no I/O.

Where it is enforced
  * ICARE (run_icare.py -> app/icare.py) is the single funnel every new entry and re-entry
    passes (RANK_MODE shadow or active), and it never sees exits: the block / size cut lives
    there, so exits are never affected.
  * Trade Ranking (run_trade_ranking.py) only takes `min_score`: the regime minimum raises the
    profile's TAKE_TRADE threshold (never lowers it). Ranking does NOT block on the
    recommender's decision: the recommender reads its candidates from md:ranking:latest:*, so
    blocking there would feed back (candidates rejected -> NO_ELIGIBLE_CANDIDATES -> WAIT ...).

Rules (mode `enforce`)
  intel gate decision REJECT             -> BLOCK  reason portfolio_intel_reject + pi:<CODE>...
  vol allow_new_entries = false          -> BLOCK  reason portfolio_intel_entries_disabled
  intel gate decision WAIT               -> HOLD   reason portfolio_intel_wait + pi:<CODE>...
                                            (a hold, not an error: the trade is not taken now)
  intel gate decision REDUCE_SIZE        -> lot_factor = PI_GATE_REDUCE_FACTOR (<= 1) when any
                                            reason is NOT a volatility-regime code; the vol part
                                            is the risk multiplier below (never applied twice)
  vol risk_multiplier (<= 1)             -> ICARE M_vol = min(spec table M_vol(regime), risk_multiplier)
  per-candidate row (same symbol + side) -> WAIT/REJECT for the recommender's own reasons
                                            (SCORE_BELOW_REGIME_MIN, POSITION_COUNT_LIMIT,
                                            CORRELATED_SECTOR_LIMIT, NO_WHOLE_LOT_*) blocks;
                                            APPROVE/REDUCE_SIZE on the same contract caps lots
                                            at the recommender's `lots`
  docs missing / older than PI_GATE_MAX_AGE_SEC
                                         -> flag PORTFOLIO_INTEL_UNCHECKED; PI_GATE_ON_STALE=pass
                                            (default) trades on, =block holds every new entry
Lots are always whole and rounded DOWN; 0 -> rejected (portfolio_intel_zero_lots, in ICARE).

Volatility multiplier — no double application
  ICARE already maps the SAME regime label (md:vol:regime:latest `regime`) through the spec §18.7
  table (LOW 0.8 / NORMAL 1.0 / HIGH 0.7 / EXTREME 0 = block). Multiplying the recommender's
  risk_multiplier (HIGH 0.75 / EXTREME 0.5 / UNKNOWN 0.75) on top would cut HIGH to 0.525.
  Chosen: ONE volatility factor, the more conservative of the two, min(M_vol, risk_multiplier),
  applied to the risk budget R_trade; the REDUCE_SIZE lot factor is used only for the
  non-volatility reasons (risk budget high, circuit warning, partial coverage, divergence,
  model drift, sector concentration).

Modes: PI_GATE_MODE=enforce (default) | shadow (computed + reported, nothing changed) | off.
"""

from __future__ import annotations

import math
import os
from dataclasses import asdict, dataclass, field
from typing import Dict, List, Mapping, Optional, Tuple

MODES = ("enforce", "shadow", "off")
CANDIDATE_SET_REASONS = frozenset({"NO_ELIGIBLE_CANDIDATES", "NO_AFFORDABLE_CANDIDATE"})
CANDIDATE_BLOCK_REASONS = frozenset({"SCORE_BELOW_REGIME_MIN", "POSITION_COUNT_LIMIT", "CORRELATED_SECTOR_LIMIT"})
CANDIDATE_BLOCK_PREFIXES = ("NO_WHOLE_LOT_",)
VOL_REASON_PREFIX = "VOL_REGIME_"
_RANK = {"APPROVE": 0, "REDUCE_SIZE": 1, "WAIT": 2, "REJECT": 3}


def _f(v) -> Optional[float]:
    try:
        if v is None or v == "":
            return None
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


@dataclass(frozen=True)
class PIGateConfig:
    mode: str = "enforce"           # enforce | shadow | off
    max_age_sec: float = 120.0      # intel / vol docs older than this are stale
    on_stale: str = "pass"          # pass (flag PORTFOLIO_INTEL_UNCHECKED) | block
    reduce_factor: float = 0.75     # lot factor for a non-volatility REDUCE_SIZE (clamped to [0, 1])
    candidate_rules: bool = True    # honour the recommender's per-candidate decision / lots

    @staticmethod
    def from_env() -> "PIGateConfig":
        d = PIGateConfig()
        mode = os.getenv("PI_GATE_MODE", d.mode).strip().lower()
        on_stale = os.getenv("PI_GATE_ON_STALE", d.on_stale).strip().lower()

        def f(name: str, default: float) -> float:
            try:
                return float(os.getenv(name, str(default)))
            except ValueError:
                return default

        return PIGateConfig(
            mode=mode if mode in MODES else d.mode,
            max_age_sec=f("PI_GATE_MAX_AGE_SEC", d.max_age_sec),
            on_stale=on_stale if on_stale in ("pass", "block") else d.on_stale,
            reduce_factor=f("PI_GATE_REDUCE_FACTOR", d.reduce_factor),
            candidate_rules=os.getenv("PI_GATE_CANDIDATE", "1") == "1",
        )


def fresh_doc(doc, now_ms: int, max_age_sec: float) -> Optional[dict]:
    """The doc when it is a dict whose ts_ms is within max_age_sec (<= 0: any age); else None."""
    if not isinstance(doc, dict):
        return None
    ts = _f(doc.get("ts_ms"))
    if ts is None or ts <= 0:
        return None
    if max_age_sec > 0 and now_ms - ts > max_age_sec * 1000.0:
        return None
    return doc


def gate_verdict(intel: Mapping) -> Tuple[str, List[str]]:
    """
    (decision, reasons) the gate enforces: `gate_decision` / `gate_reasons` when published; for an
    older doc, `decision` unless it is a WAIT raised only by candidate-set codes (-> next level down).
    """
    d = str(intel.get("gate_decision") or "").upper()
    if d in _RANK:
        return d, [str(x) for x in intel.get("gate_reasons") or []]
    d = str(intel.get("decision") or "").upper()
    reasons = [str(x) for x in intel.get("reasons") or []]
    if d not in _RANK:
        return "", reasons
    kept = [x for x in reasons if x not in CANDIDATE_SET_REASONS]
    if d == "WAIT" and len(kept) < len(reasons):
        # Can't tell whether a kept code is also a WAIT one: only drop the WAIT when every kept
        # code is a REDUCE-level / informational one the recommender is known to emit.
        if all(not _is_wait_code(x) for x in kept):
            d = "REDUCE_SIZE" if kept else "APPROVE"
    return d, kept


_WAIT_CODES = frozenset({"LOW_DATA_COVERAGE", "BROKER_FUNDS_UNAVAILABLE", "RECONCILIATION_MISMATCH",
                         "DISORDERLY_VOLATILITY"})


def _is_wait_code(code: str) -> bool:
    return code in _WAIT_CODES or code.endswith("_STALE")


def match_candidate(intel: Mapping, symbol: str, side: str) -> Optional[dict]:
    sym, sd = symbol.upper(), side.upper()
    for row in intel.get("candidates") or []:
        if isinstance(row, dict) and str(row.get("symbol") or "").upper() == sym \
                and str(row.get("side") or "").upper() == sd:
            return row
    return None


@dataclass(frozen=True)
class GateResult:
    mode: str
    checked: bool                               # both docs fresh
    action: str                                 # ALLOW | REDUCE | HOLD | BLOCK
    decision: str = ""                          # the recommender's gate decision ("" unknown)
    block_reasons: List[str] = field(default_factory=list)   # ICARE reason codes (empty = not blocked)
    pi_reasons: List[str] = field(default_factory=list)
    risk_multiplier: Optional[float] = None     # <= 1, folded into ICARE's M_vol with min()
    lot_factor: Optional[float] = None          # <= 1, non-volatility REDUCE_SIZE
    max_lots: Optional[int] = None              # recommender's lots for this exact contract
    min_score: Optional[float] = None
    vol_regime: str = ""
    flags: List[str] = field(default_factory=list)
    candidate: Optional[Dict[str, object]] = None

    @property
    def enforced(self) -> bool:
        return self.mode == "enforce"

    def to_dict(self) -> dict:
        return asdict(self)


def evaluate_gate(
    intel_raw, vol_raw, symbol: str, side: str, tradingsymbol: str, now_ms: int,
    cfg: PIGateConfig = PIGateConfig(),
) -> GateResult:
    """Gate one new-entry candidate. `intel_raw` / `vol_raw` are parsed docs (or None)."""
    if cfg.mode == "off":
        return GateResult(mode="off", checked=False, action="ALLOW")
    intel = fresh_doc(intel_raw, now_ms, cfg.max_age_sec)
    vol = fresh_doc(vol_raw, now_ms, cfg.max_age_sec)
    flags: List[str] = []
    block: List[str] = []
    hold = False
    pi_reasons: List[str] = []
    decision = ""
    risk_mult = lot_factor = min_score = None
    max_lots: Optional[int] = None
    row_out = None
    regime = ""

    if intel is None:
        flags.append("PI_INTEL_MISSING" if not isinstance(intel_raw, dict) else "PI_INTEL_STALE")
    if vol is None:
        flags.append("PI_VOL_MISSING" if not isinstance(vol_raw, dict) else "PI_VOL_STALE")
    checked = intel is not None and vol is not None
    if not checked:
        flags.append("PORTFOLIO_INTEL_UNCHECKED")
        if cfg.on_stale == "block":
            block.append("portfolio_intel_unavailable")
            hold = True

    if vol is not None:
        regime = str(vol.get("regime") or "").upper()
        rm = _f(vol.get("risk_multiplier"))
        if rm is not None:
            risk_mult = round(min(max(rm, 0.0), 1.0), 4)
        min_score = _f(vol.get("min_score"))
        if vol.get("allow_new_entries") is False:
            block.append("portfolio_intel_entries_disabled")
            pi_reasons.append("ALLOW_NEW_ENTRIES_FALSE")

    if intel is not None:
        decision, reasons = gate_verdict(intel)
        pi_reasons.extend(r for r in reasons if r not in pi_reasons)
        coded = [f"pi:{r}" for r in reasons]
        if decision == "REJECT":
            block.append("portfolio_intel_reject")
            block.extend(coded)
        elif decision == "WAIT":
            block.append("portfolio_intel_wait")
            block.extend(coded)
            hold = True
        elif decision == "REDUCE_SIZE":
            if any(not r.startswith(VOL_REASON_PREFIX) for r in reasons) or not reasons:
                lot_factor = round(min(max(cfg.reduce_factor, 0.0), 1.0), 4)

        if cfg.candidate_rules:
            row = match_candidate(intel, symbol, side)
            if row is not None:
                rd = str(row.get("decision") or "").upper()
                rr = [str(x) for x in row.get("reasons") or []]
                own = [x for x in rr if x in CANDIDATE_BLOCK_REASONS or x.startswith(CANDIDATE_BLOCK_PREFIXES)]
                row_out = {"decision": rd, "reasons": rr, "lots": row.get("lots"),
                           "tradingsymbol": row.get("tradingsymbol") or ""}
                if rd in ("WAIT", "REJECT") and own:
                    block.append(f"portfolio_intel_candidate_{rd.lower()}")
                    block.extend(f"pi:{x}" for x in own)
                    hold = hold or rd == "WAIT"
                elif rd in ("APPROVE", "REDUCE_SIZE"):
                    same = (str(row.get("tradingsymbol") or "") == (tradingsymbol or "")) and bool(tradingsymbol)
                    lots = _f(row.get("lots"))
                    if same and lots is not None and lots >= 1:
                        max_lots = int(math.floor(lots))

    # Dedup, order kept
    seen: set = set()
    block = [b for b in block if not (b in seen or seen.add(b))]
    hard = [b for b in block if b in ("portfolio_intel_reject", "portfolio_intel_entries_disabled",
                                      "portfolio_intel_candidate_reject")]
    if block:
        action = "BLOCK" if hard or not hold else "HOLD"
    elif (lot_factor is not None and lot_factor < 1.0) or (risk_mult is not None and risk_mult < 1.0) \
            or max_lots is not None:
        action = "REDUCE"
    else:
        action = "ALLOW"
    if cfg.mode == "shadow" and action != "ALLOW":
        flags.append(f"PI_GATE_SHADOW_{action}")
    return GateResult(
        mode=cfg.mode, checked=checked, action=action, decision=decision, block_reasons=block,
        pi_reasons=pi_reasons, risk_multiplier=risk_mult, lot_factor=lot_factor, max_lots=max_lots,
        min_score=min_score, vol_regime=regime, flags=flags, candidate=row_out,
    )


def regime_min_score(vol_raw, configured: float, now_ms: int, cfg: PIGateConfig = PIGateConfig()) -> Optional[float]:
    """
    The vol regime's min_score when it RAISES the configured ranking threshold, the doc is fresh and
    the gate enforces; None otherwise (shadow / off / stale / not higher -> configured threshold stays).
    """
    if cfg.mode != "enforce":
        return None
    vol = fresh_doc(vol_raw, now_ms, cfg.max_age_sec)
    ms = _f(vol.get("min_score")) if vol else None
    if ms is None or ms <= configured:
        return None
    return ms
