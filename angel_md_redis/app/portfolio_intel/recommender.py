"""
Portfolio Intelligence recommender (spec "Portfolio Exposure Monitor" §6–§10). Pure, no I/O.

    portfolio_result = evaluate(market, candidates, exposure, pending, funds, limits, history, circuit, cfg, now_ms)

It RECOMMENDS; it never places orders and never raises a hard limit:
  * Risk Management (ICARE) still validates every trade, the Circuit Breaker /
    kill switch always wins (TRIPPED -> REJECT), and the volatility risk
    multiplier can only cut risk (<= 1).

Capital
    Shared spec §18.3 rule (app/risk_management.deploy_budget — same as ICARE / Capital Allocation):
    C_available  = broker available cash - capital reserved for pending entry orders
    C_reserve    = max(reserve_min, total capital x reserve_pct / 100)   (total unknown -> available)
    C_deployable = min(max(0, C_available - C_reserve), C_available x u_max_pct / 100)
Risk
    R_portfolio  = sum(remaining loss to SL of open positions) + pending-order risk
    R_remaining  = max(0, R_limit - R_portfolio)
Per candidate (rank order, budgets consumed as they are granted)
    w_i = S_i / sum(S_j),  A_i = C_deployable x w_i  then per-position / sector caps
    L_risk   = floor(R_allowed / R_per_lot)
    L_budget = floor(A_i / C_one_lot)
    lots     = min(L_risk, L_budget, liquidity lots, max lots)   (< 1 -> skipped, never rounded up)

Decision  REJECT (new entries blocked) > WAIT (do not enter now) > REDUCE_SIZE > APPROVE.

gate_decision / gate_reasons  the same, WITHOUT the codes that only describe this cycle's candidate set
    (NO_ELIGIBLE_CANDIDATES, NO_AFFORDABLE_CANDIDATE, SECTOR_CONCENTRATION raised only by candidates):
    the market / portfolio-wide verdict the entry gate (app/portfolio_intel/gate.py) enforces on a
    trade the recommender may not have seen (ICARE consumes md:probability while candidates come
    from md:ranking:latest:*), so an empty candidate book cannot freeze every entry.
"""

from __future__ import annotations

import math
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from app.portfolio_intel.config import IntelConfig
from app.risk_management import deploy_budget
from app.portfolio_intel.stress import correlated_count, stress_test

DECISIONS = ("APPROVE", "REDUCE_SIZE", "WAIT", "REJECT")
_RANK = {d: i for i, d in enumerate(DECISIONS)}


def _f(v, default: Optional[float] = None) -> Optional[float]:
    try:
        if v is None or v == "":
            return default
        x = float(v)
    except (TypeError, ValueError):
        return default
    return x if math.isfinite(x) else default


def _worse(a: str, b: str) -> str:
    return a if _RANK[a] >= _RANK[b] else b


def direction(side: str) -> str:
    s = str(side or "").upper()
    return "BULLISH" if s in ("CE", "CALL", "BUY CALL") else "BEARISH" if s in ("PE", "PUT", "BUY PUT") else "NEUTRAL"


# ── Capital & risk ──────────────────────────────────────────────────────

def capital_budget(available: float, pending_reserved: float, cfg: IntelConfig,
                   total_capital: Optional[float] = None) -> Dict[str, float]:
    available = max(_f(available, 0.0) or 0.0, 0.0)
    pending_reserved = max(_f(pending_reserved, 0.0) or 0.0, 0.0)
    c_avail = max(0.0, available - pending_reserved)
    total = _f(total_capital)
    reserve, c_deploy, b_new = deploy_budget(total if total and total > 0 else available, c_avail,
                                             cfg.reserve_pct, cfg.u_max_pct)
    if cfg.reserve_min > reserve:
        reserve = cfg.reserve_min
        b_new = min(max(0.0, c_avail - reserve), b_new)
    return {
        "available": round(available, 2),
        "pending_reserved": round(pending_reserved, 2),
        "reserve": round(reserve, 2),
        "deployable": round(b_new, 2),
    }


def proportional_allocation(scores: Mapping[str, float], budget: float) -> Dict[str, float]:
    """w_i = S_i / sum S_j ; A_i = budget x w_i (non-positive scores get nothing)."""
    pos = {k: max(0.0, float(v)) for k, v in scores.items()}
    tot = sum(pos.values())
    if tot <= 0 or budget <= 0:
        return {k: 0.0 for k in scores}
    return {k: round(budget * v / tot, 2) for k, v in pos.items()}


def capped_allocation(scores: Mapping[str, float], groups: Mapping[str, str], budget: float,
                      max_position: float, max_group: float, redistribute: bool = True) -> Dict[str, float]:
    """
    Proportional weights, then per-position and per-group (sector) caps. Freed budget is redistributed
    proportionally to the candidates still under every cap; whatever cannot be placed stays as cash.
    """
    alloc = {k: 0.0 for k in scores}
    active = {k for k, v in scores.items() if v > 0}
    remaining = budget
    for _ in range(len(scores) + 1):
        if remaining <= 0.01 or not active:
            break
        share = proportional_allocation({k: scores[k] for k in active}, remaining)
        placed = 0.0
        for k in sorted(active):
            g = groups.get(k, "")
            g_used = sum(alloc[j] for j in alloc if groups.get(j, "") == g)
            room = min(max_position - alloc[k], max_group - g_used)
            add = max(0.0, min(share[k], room))
            alloc[k] += add
            placed += add
        remaining -= placed
        active = {k for k in active
                  if alloc[k] < max_position - 0.01
                  and sum(alloc[j] for j in alloc if groups.get(j, "") == groups.get(k, "")) < max_group - 0.01}
        if not redistribute or placed <= 0.01:
            break
    return {k: round(v, 2) for k, v in alloc.items()}


def lots_allowed(r_allowed: float, r_per_lot: float, c_allocated: float, c_one_lot: float,
                 caps: Sequence[Optional[float]] = ()) -> Tuple[int, Dict[str, Optional[int]]]:
    """min(L_risk, L_budget, *caps) as a whole number; 0 when no whole lot qualifies."""
    l_risk = int(math.floor(r_allowed / r_per_lot)) if r_per_lot and r_per_lot > 0 else 0
    l_budget = int(math.floor(c_allocated / c_one_lot)) if c_one_lot and c_one_lot > 0 else 0
    parts: Dict[str, Optional[int]] = {"risk": max(l_risk, 0), "budget": max(l_budget, 0)}
    for i, c in enumerate(caps):
        if c is not None:
            parts[f"cap{i}"] = int(math.floor(c))
    return max(0, min(v for v in parts.values() if v is not None)), parts


# ── Candidate normalisation ─────────────────────────────────────────────

def normalise_candidate(c: Mapping, sectors: Mapping[str, str]) -> Dict[str, object]:
    """Ranking payload (md:ranking:latest:*) or a plain dict -> the fields the recommender needs."""
    sym = str(c.get("symbol") or "").upper()
    premium = _f(c.get("premium"))
    lot = _f(c.get("lot_size"))
    sl_pct = _f(c.get("initial_stop_loss_pct"), _f(c.get("rank_initial_stop_loss_pct")))
    if sl_pct is None and premium and _f(c.get("sl_premium")) is not None:
        sl_pct = max(0.0, (premium - _f(c.get("sl_premium"))) / premium * 100.0)
    cost = _f(c.get("cost_per_lot"), 0.0) or 0.0
    one_lot = premium * lot + cost if premium and lot else None
    r_lot = _f(c.get("risk_per_lot"))
    if r_lot is None and premium and lot and sl_pct:
        r_lot = premium * lot * sl_pct / 100.0 + cost
    score = _f(c.get("score"), _f(c.get("trade_score")))
    return {
        "symbol": sym,
        "side": str(c.get("side") or "").upper(),
        "direction": direction(c.get("side") or c.get("direction") or ""),
        "tradingsymbol": c.get("tradingsymbol") or c.get("option") or "",
        "sector": str(c.get("sector") or c.get("rank_sector") or sectors.get(sym) or "UNMAPPED"),
        "score": score,
        "probability": _f(c.get("probability")),
        "expected_value": _f(c.get("expected_value"), _f(c.get("rank_expected_value"))),
        "decision_in": str(c.get("decision") or c.get("rank_decision") or "").upper(),
        "premium": premium,
        "lot_size": lot,
        "one_lot_capital": None if one_lot is None else round(one_lot, 2),
        "risk_per_lot": None if r_lot is None else round(r_lot, 2),
        "max_lots": _f(c.get("max_lots"), _f(c.get("feasible_lots"), _f(c.get("rank_feasible_lots")))),
        "spread_pct": _f(c.get("spread_pct")),
    }


# ── Main service ────────────────────────────────────────────────────────

def evaluate(
    market: Mapping,
    candidates: Sequence[Mapping],
    exposure: Mapping,
    pending: Sequence[Mapping],
    funds: Mapping,
    limits: Mapping,
    history: Optional[Mapping],
    circuit: Optional[Mapping],
    cfg: IntelConfig,
    now_ms: int,
    sectors: Optional[Mapping[str, str]] = None,
    corr_model=None,
) -> Dict[str, object]:
    """
    market    {"breadth": compute_breadth(...), "volatility": classify_market(...)}
    exposure  compute_exposure(...) snapshot (open positions, risk_to_sl, by_sector, flags)
    pending   [{trade_id, symbol, side, capital, risk}] entries still executing
    funds     {available_cash, total_capital, ts_ms, open_positions}  (md:account:latest)
    limits    {max_open_trades, max_portfolio_risk_pct, portfolio_risk_limit, max_risk_per_trade,
               max_risk_pct, max_lots_per_trade}
    history   md:portfolio:intel:model doc {model_version, drift:{status, confidence_multiplier}, ...} or None
    circuit   {state: ARMED/WARNING/TRIPPED, kill_switch: bool}
    """
    sectors = sectors or {}
    breadth = market.get("breadth") or {}
    vol = market.get("volatility") or {}
    reasons: List[str] = []
    decision = "APPROVE"
    gate_reasons: List[str] = []
    gate_decision = "APPROVE"

    def flag(d: str, code: str, portfolio_wide: bool = True) -> None:
        nonlocal decision, gate_decision
        decision = _worse(decision, d)
        if code not in reasons:
            reasons.append(code)
        if portfolio_wide:
            gate_decision = _worse(gate_decision, d)
            if code not in gate_reasons:
                gate_reasons.append(code)

    # ── inputs freshness / data quality ─────────────────────────────────
    max_age = cfg.max_snapshot_age_sec * 1000.0
    for name, doc in (("BREADTH", breadth), ("VOLATILITY", vol), ("EXPOSURE", exposure)):
        ts = _f(doc.get("ts_ms")) if doc else None
        if not doc or ts is None or now_ms - ts > max_age:
            flag("WAIT", f"{name}_STALE")
    bflags = breadth.get("flags") or []
    if "LOW_COVERAGE" in bflags or "EMPTY_UNIVERSE" in bflags:
        flag("WAIT", "LOW_DATA_COVERAGE")
    elif "PARTIAL_COVERAGE" in bflags:
        flag("REDUCE_SIZE", "PARTIAL_DATA_COVERAGE")

    # ── hard blocks (never overridden) ──────────────────────────────────
    circuit = circuit or {}
    cstate = str(circuit.get("state") or "").upper()
    if cstate == "TRIPPED":
        flag("REJECT", "CIRCUIT_BREAKER_TRIPPED")
    elif cstate == "WARNING":
        flag("REDUCE_SIZE", "CIRCUIT_BREAKER_WARNING")
    if circuit.get("kill_switch"):
        flag("REJECT", "KILL_SWITCH_ACTIVE")
    eflags = list(exposure.get("flags") or [])
    if "DAILY_LOSS_LIMIT" in eflags:
        flag("REJECT", "DAILY_LOSS_LIMIT")
    if "MARGIN_UTILIZATION_LIMIT" in eflags:
        flag("REJECT", "MARGIN_UTILIZATION_LIMIT")

    # ── reconciliation with the broker before new exposure ──────────────
    open_n = int(_f(exposure.get("open_positions"), 0) or 0)
    broker_n = _f(funds.get("open_positions")) if funds else None
    if not funds:
        flag("WAIT", "BROKER_FUNDS_UNAVAILABLE")
    elif broker_n is not None and int(broker_n) != open_n:
        flag("WAIT", "RECONCILIATION_MISMATCH")

    # ── capital ─────────────────────────────────────────────────────────
    total_cap = _f(funds.get("total_capital"), _f(exposure.get("total_capital"), 0.0)) or 0.0
    available = _f(funds.get("available_cash"), total_cap) or 0.0
    pend_cap = sum(_f(p.get("capital"), 0.0) or 0.0 for p in pending)
    pend_risk = sum(_f(p.get("risk"), 0.0) or 0.0 for p in pending)
    cap = capital_budget(available, pend_cap, cfg, total_capital=total_cap)
    if cap["deployable"] <= 0:
        flag("REJECT", "NO_DEPLOYABLE_CAPITAL")

    # ── risk budget ─────────────────────────────────────────────────────
    r_limit = _f(limits.get("portfolio_risk_limit"))
    if r_limit is None:
        r_limit = total_cap * (_f(limits.get("max_portfolio_risk_pct"), 5.0) or 0.0) / 100.0
    r_open = _f(exposure.get("risk_to_sl"), 0.0) or 0.0
    r_portfolio = r_open + pend_risk
    r_remaining = max(0.0, r_limit - r_portfolio)
    used_pct = round(r_portfolio / r_limit * 100.0, 2) if r_limit > 0 else None
    if r_remaining <= 0:
        flag("REJECT", "PORTFOLIO_RISK_BUDGET_EXHAUSTED")
    elif used_pct is not None and used_pct >= cfg.risk_budget_warn_pct:
        flag("REDUCE_SIZE", "PORTFOLIO_RISK_BUDGET_HIGH")
    stress = stress_test(exposure.get("positions") or [], pending, corr_model, sectors or {},
                         cfg.stress_gap_pct, cfg.correlation_threshold)
    stress["limit"] = round(r_limit * cfg.stress_limit_mult, 2)
    stress["cluster_limit"] = round(r_limit * cfg.cluster_risk_pct / 100.0, 2)
    if r_limit > 0 and stress["stress_loss"] > stress["limit"]:
        flag("REDUCE_SIZE", "STRESS_LOSS_HIGH")
    if r_limit > 0 and len(stress["worst_cluster"]) > 1 and stress["cluster_loss"] > stress["cluster_limit"]:
        flag("REDUCE_SIZE", "CORRELATED_CLUSTER_RISK")
    max_open = int(_f(limits.get("max_open_trades"), 5) or 5)
    slots = max(0, max_open - open_n - len(pending))
    if slots <= 0:
        flag("REJECT", "MAX_OPEN_POSITIONS")

    # ── volatility regime ───────────────────────────────────────────────
    regime = str(vol.get("regime") or "UNKNOWN").upper()
    risk_mult = min(1.0, _f(vol.get("risk_multiplier"), cfg.risk_multiplier.get(regime, 1.0)) or 0.0)
    if vol and vol.get("allow_new_entries") is False:
        flag("WAIT", "DISORDERLY_VOLATILITY")
    if regime in ("HIGH", "EXTREME"):
        flag("REDUCE_SIZE", f"VOL_REGIME_{regime}")
    elif regime == "UNKNOWN":
        flag("REDUCE_SIZE", "VOL_REGIME_UNKNOWN")
    min_score = max(cfg.min_candidate_score, _f(vol.get("min_score"), cfg.min_candidate_score) or 0.0)

    # ── breadth context ─────────────────────────────────────────────────
    part = str(breadth.get("participation") or "UNKNOWN")
    div = (breadth.get("divergence") or {}).get("type")
    if div:
        flag("REDUCE_SIZE", div)

    # ── historical model / drift ────────────────────────────────────────
    history = history or {}
    drift = history.get("drift") or {}
    model_mult = _f(drift.get("confidence_multiplier"), 1.0)
    dstat = str(drift.get("status") or ("NO_MODEL" if not history else "OK")).upper()
    if dstat == "DISABLED":
        flag("REDUCE_SIZE", "MODEL_DRIFT_DISABLED")
        model_mult = 0.0
    elif dstat == "DEGRADED":
        flag("REDUCE_SIZE", "MODEL_DRIFT_DEGRADED")
    elif dstat == "NO_MODEL" and "NO_VALIDATED_MODEL" not in reasons:
        reasons.append("NO_VALIDATED_MODEL")       # informational: deterministic checks still apply
    confidence = round((_f(breadth.get("confidence"), 0.0) or 0.0) * (model_mult if model_mult is not None else 1.0), 4)

    # ── position count policy (possible outcomes, not targets) ─────────
    regime_cap = int(cfg.regime_max_new.get(regime, cfg.regime_max_new.get("UNKNOWN", 3)))
    if regime == "HIGH" and part not in ("BROAD_ADVANCE", "BROAD_DECLINE"):
        regime_cap = min(regime_cap, cfg.high_vol_narrow_max_new)
    if part in ("WEAK", "UNKNOWN"):
        regime_cap = min(regime_cap, cfg.weak_breadth_max_new)
    count_cap = min(slots, regime_cap)

    # ── candidates: filter, rank, group ─────────────────────────────────
    per_trade_risk = (_f(limits.get("max_risk_per_trade"), float("inf")) or 0.0)
    if total_cap > 0 and _f(limits.get("max_risk_pct")) is not None:
        per_trade_risk = min(per_trade_risk, total_cap * float(limits["max_risk_pct"]) / 100.0)
    per_trade_risk = per_trade_risk * risk_mult
    max_lots_limit = _f(limits.get("max_lots_per_trade"))

    open_syms = {(str(p.get("symbol") or "").upper(), str(p.get("side") or "").upper())
                 for p in exposure.get("positions") or []}
    open_syms |= {(str(p.get("symbol") or "").upper(), str(p.get("side") or "").upper()) for p in pending}
    group_count: Dict[Tuple[str, str], int] = {}
    for sym, side in open_syms:
        k = (sectors.get(sym) or "UNMAPPED", direction(side))
        group_count[k] = group_count.get(k, 0) + 1

    rows = [normalise_candidate(c, sectors) for c in candidates]
    out_rows: List[Dict[str, object]] = []
    eligible: List[Dict[str, object]] = []
    for c in rows:
        why: List[str] = []
        if c["decision_in"] in ("REJECT", "DATA_INSUFFICIENT"):
            why.append(f"UPSTREAM_{c['decision_in']}")
        if c["score"] is None:
            why.append("NO_SCORE")
        elif c["score"] < min_score:
            why.append("SCORE_BELOW_REGIME_MIN")
        if not c["one_lot_capital"] or not c["risk_per_lot"]:
            why.append("NO_PRICE_OR_RISK")
        if (c["symbol"], c["side"]) in open_syms:
            why.append("ALREADY_OPEN_OR_PENDING")
        if why:
            out_rows.append({**c, "decision": "REJECT", "reasons": why, "lots": 0, "allocated": 0.0})
        else:
            eligible.append(c)
    eligible.sort(key=lambda c: (-(c["score"] or 0.0), -(c["expected_value"] or 0.0), c["symbol"]))

    concentration: List[str] = []
    for sec, d in sorted({(s, dr) for (s, dr) in group_count}):
        if group_count[(sec, d)] >= cfg.max_same_sector_positions:
            concentration.append(f"{sec}:{d}:{group_count[(sec, d)]}_open")
    open_concentration = bool(concentration)
    selected: List[Dict[str, object]] = []
    book = sorted(open_syms)
    for c in eligible:
        k = (c["sector"], c["direction"])
        if corr_model is not None:
            n_corr, with_ = correlated_count(corr_model, (c["symbol"], c["side"]),
                                             book + [(x["symbol"], x["side"]) for x in selected],
                                             sectors or {}, cfg.correlation_threshold)
            if n_corr >= cfg.max_correlated_positions:
                out_rows.append({**c, "decision": "WAIT", "reasons": ["CORRELATED_POSITION_LIMIT"], "lots": 0,
                                 "allocated": 0.0, "correlated_with": with_})
                w = f"{c['symbol']}:{c['direction']}:correlated_with_{n_corr}"
                if w not in concentration:
                    concentration.append(w)
                continue
        if group_count.get(k, 0) >= cfg.max_same_sector_positions:
            out_rows.append({**c, "decision": "WAIT", "reasons": ["CORRELATED_SECTOR_LIMIT"], "lots": 0,
                             "allocated": 0.0})
            w = f"{k[0]}:{k[1]}:candidate_capped"
            if w not in concentration:
                concentration.append(w)
            continue
        if len(selected) >= count_cap:
            out_rows.append({**c, "decision": "WAIT", "reasons": ["POSITION_COUNT_LIMIT"], "lots": 0,
                             "allocated": 0.0})
            continue
        group_count[k] = group_count.get(k, 0) + 1
        selected.append(c)
    if concentration:
        flag("REDUCE_SIZE", "SECTOR_CONCENTRATION", portfolio_wide=open_concentration)
    if not eligible:
        flag("WAIT", "NO_ELIGIBLE_CANDIDATES", portfolio_wide=False)

    # ── allocation & lots ───────────────────────────────────────────────
    budget = cap["deployable"]
    alloc = capped_allocation(
        {c["symbol"] + ":" + c["side"]: float(c["score"] or 0.0) for c in selected},
        {c["symbol"] + ":" + c["side"]: c["sector"] for c in selected},
        budget, budget * cfg.max_position_pct / 100.0, budget * cfg.max_sector_pct / 100.0)
    blocked = decision in ("REJECT", "WAIT")
    r_left, c_left = r_remaining, budget
    recommended = 0
    for c in selected:
        key = c["symbol"] + ":" + c["side"]
        a_i = min(alloc.get(key, 0.0), c_left)
        r_allowed = min(per_trade_risk, r_left)
        lots, parts = lots_allowed(r_allowed, c["risk_per_lot"], a_i, c["one_lot_capital"],
                                   (c["max_lots"], max_lots_limit))
        why: List[str] = []
        if lots < 1:
            d = "REJECT"
            why.append("NO_WHOLE_LOT_" + ("RISK" if parts["risk"] < 1 else "BUDGET" if parts["budget"] < 1 else "CAP"))
        else:
            d = "APPROVE"
            if risk_mult < 1.0:
                why.append("VOL_RISK_MULTIPLIER")
                d = "REDUCE_SIZE"
            if parts["risk"] < parts["budget"]:
                why.append("RISK_LIMITED")
                d = "REDUCE_SIZE"
            if decision == "REDUCE_SIZE":
                d = "REDUCE_SIZE"
            if blocked:
                d = decision
                why.append("PORTFOLIO_" + decision)
        used_c = lots * c["one_lot_capital"] if lots >= 1 and not blocked else 0.0
        used_r = lots * c["risk_per_lot"] if lots >= 1 and not blocked else 0.0
        c_left -= used_c
        r_left -= used_r
        recommended += 1 if lots >= 1 and not blocked else 0
        out_rows.append({**c, "decision": d, "reasons": why, "lots": lots, "lots_by": parts,
                         "allocated": round(a_i, 2), "capital_used": round(used_c, 2),
                         "risk_used": round(used_r, 2)})
    if not blocked and selected and recommended == 0:
        flag("WAIT", "NO_AFFORDABLE_CANDIDATE", portfolio_wide=False)
        for row in out_rows:
            if row["decision"] in ("APPROVE", "REDUCE_SIZE"):
                row["decision"] = "WAIT"
    order = {d: i for i, d in enumerate(("APPROVE", "REDUCE_SIZE", "WAIT", "REJECT"))}
    out_rows.sort(key=lambda r: (order[r["decision"]], -(r["score"] or 0.0)))

    return {
        "ts_ms": now_ms,
        "model_version": cfg.model_version,
        "decision": decision,
        "reasons": reasons,
        "gate_decision": gate_decision,
        "gate_reasons": gate_reasons,
        "recommended_positions": recommended if decision not in ("REJECT", "WAIT") else 0,
        "position_count_cap": count_cap,
        "eligible_candidates": len(eligible),
        "candidate_counts": {
            "total": len(rows),
            "bullish": sum(1 for c in rows if c["direction"] == "BULLISH"),
            "bearish": sum(1 for c in rows if c["direction"] == "BEARISH"),
            "neutral": sum(1 for c in rows if c["direction"] == "NEUTRAL"),
        },
        "capital": {**cap, "total_capital": round(total_cap, 2),
                    "unallocated_cash": round(max(0.0, c_left), 2)},
        "risk": {"limit": round(r_limit, 2), "open": round(r_open, 2), "pending": round(pend_risk, 2),
                 "portfolio": round(r_portfolio, 2), "remaining": round(r_remaining, 2), "used_pct": used_pct,
                 "per_trade_cap": None if math.isinf(per_trade_risk) else round(per_trade_risk, 2),
                 "risk_multiplier": risk_mult},
        "exposure": {"open_positions": open_n, "pending_orders": len(pending),
                     "deployed": _f(exposure.get("deployed"), 0.0), "net_delta": _f(exposure.get("net_delta")),
                     "by_sector_pct": exposure.get("by_sector_pct") or {}, "flags": eflags},
        "concentration_warnings": concentration,
        "stress": stress,
        "market": {"regime": regime, "participation": part, "breadth_pct": breadth.get("breadth_pct"),
                   "coverage_pct": (breadth.get("coverage") or {}).get("coverage_pct"), "divergence": div,
                   "min_score": min_score},
        "ai": {"confidence": confidence, "drift_status": dstat,
               "model_version": history.get("model_version") or None,
               "evidence": history.get("evidence") or None},
        "candidates": out_rows,
    }
