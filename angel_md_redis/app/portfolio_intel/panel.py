"""
Streamlit "Portfolio Intelligence" panel (spec "Portfolio Exposure Monitor" §11).

`panel_view()` is pure (dict in -> display dict out, unit-tested);
`render_portfolio_intelligence(st, r)` is the only Streamlit-aware function and
is called from streamlit_app.py with the `streamlit` module and a Redis client.
Read-only: it never writes to Redis.
"""

from __future__ import annotations

import json
import time
from typing import Any, Dict, List, Optional

BREADTH_KEY = "md:portfolio:breadth:latest"
VOL_KEY = "md:vol:regime:latest"
INTEL_KEY = "md:portfolio:intel:latest"
MODEL_KEY = "md:portfolio:intel:model"


def _load(r, key: str) -> Dict[str, Any]:
    try:
        raw = r.get(key)
        d = json.loads(raw) if raw else {}
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _pct(v: Any, nd: int = 1, sign: bool = False) -> str:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return "—"
    return f"{x:+.{nd}f}%" if sign else f"{x:.{nd}f}%"


def _age(ts: Any, now_ms: int) -> str:
    try:
        s = (now_ms - int(float(ts))) / 1000.0
    except (TypeError, ValueError):
        return "never"
    return f"{s:.0f}s ago" if s < 120 else f"{s / 60:.0f}m ago"


def panel_view(breadth: Dict[str, Any], vol: Dict[str, Any], intel: Dict[str, Any],
               model: Optional[Dict[str, Any]] = None, now_ms: Optional[int] = None) -> Dict[str, Any]:
    """Display-ready figures for the panel; every missing input renders as '—', never as zero."""
    now_ms = now_ms or int(time.time() * 1000)
    cov = breadth.get("coverage") or {}
    exp = intel.get("exposure") or {}
    cap = intel.get("capital") or {}
    risk = intel.get("risk") or {}
    kpis = [
        ("Stocks monitored", str(cov.get("universe", "—"))),
        ("Data coverage", _pct(cov.get("coverage_pct"), 0)),
        ("Advancing / declining", f"{breadth.get('advancing', '—')} / {breadth.get('declining', '—')}"
         if breadth else "— / —"),
        ("Active positions", str(exp.get("open_positions", "—"))),
    ]
    mix = [("Advancing", _pct(breadth.get("advancing_pct"))), ("Declining", _pct(breadth.get("declining_pct"))),
           ("Unchanged", _pct(breadth.get("unchanged_pct")))]
    actions = [
        ("Eligible candidates", str(intel.get("eligible_candidates", "—"))),
        ("Positions within limits", str(intel.get("recommended_positions", "—"))),
        ("Concentration warnings", str(len(intel.get("concentration_warnings") or [])) if intel else "—"),
    ]
    ratio = breadth.get("ad_ratio")
    headline = {
        "decision": intel.get("decision") or "NO_DATA",
        "reasons": intel.get("reasons") or [],
        "regime": vol.get("regime") or "—",
        "participation": breadth.get("participation") or "—",
        "breadth_pct": _pct(breadth.get("breadth_pct"), 1, sign=True),
        "ad_ratio": "unavailable" if breadth and ratio is None else ("—" if ratio is None else f"{float(ratio):.2f}"),
        "divergence": (breadth.get("divergence") or {}).get("type") or "none",
        "risk_multiplier": vol.get("risk_multiplier", "—"),
        "updated": _age(intel.get("ts_ms"), now_ms),
    }
    capital = [("Available", cap.get("available")), ("Pending reserved", cap.get("pending_reserved")),
               ("Protected reserve", cap.get("reserve")), ("Deployable", cap.get("deployable")),
               ("Risk limit", risk.get("limit")), ("Risk in use", risk.get("portfolio")),
               ("Risk remaining", risk.get("remaining"))]
    short = [{"Window": k, "Rising": v.get("rising"), "Falling": v.get("falling"),
              "Breadth %": v.get("breadth_pct"), "Measured": v.get("measured")}
             for k, v in (breadth.get("short_term") or {}).items()]
    sectors = [{"Sector": k, "Stocks": v.get("stocks"), "Adv %": v.get("advancing_pct"),
                "Breadth %": v.get("breadth_pct"),
                "Vol regime": ((vol.get("sectors") or {}).get(k) or {}).get("regime", "—")}
               for k, v in (breadth.get("sectors") or {}).items()]
    cands = [{"Symbol": c.get("symbol"), "Side": c.get("side"), "Sector": c.get("sector"), "Score": c.get("score"),
              "Decision": c.get("decision"), "Lots": c.get("lots"), "Allocated": c.get("allocated"),
              "Reasons": ", ".join(c.get("reasons") or [])} for c in intel.get("candidates") or []]
    vcomp = [{"Component": k, "Value": v.get("value", v.get("median_rv", v.get("median_iv"))),
              "Percentile": v.get("percentile"), "Regime": v.get("regime")}
             for k, v in (vol.get("components") or {}).items()]
    model = model or {}
    hist = {
        "model_version": model.get("model_version") or "none",
        "drift": (model.get("drift") or {}).get("status") or "NO_MODEL",
        "walk_forward": (model.get("walk_forward") or {}).get("status") or "—",
        "trades": model.get("trades"),
        "ai_confidence": (intel.get("ai") or {}).get("confidence"),
    }
    return {"kpis": kpis, "mix": mix, "actions": actions, "headline": headline, "capital": capital,
            "short_term": short, "sectors": sectors, "candidates": cands, "vol_components": vcomp,
            "historical": hist, "warnings": intel.get("concentration_warnings") or [],
            "flags": sorted(set((breadth.get("flags") or []) + (vol.get("flags") or [])))}


def render_portfolio_intelligence(st, r) -> None:  # pragma: no cover - Streamlit UI
    now_ms = int(time.time() * 1000)
    v = panel_view(_load(r, BREADTH_KEY), _load(r, VOL_KEY), _load(r, INTEL_KEY), _load(r, MODEL_KEY), now_ms)
    h = v["headline"]
    st.caption("Recommends only — Risk Management, the Circuit Breaker and the Order Executor still decide. "
               f"Snapshot {h['updated']} (run_portfolio_intel.py).")
    st.markdown(f"**Recommendation: {h['decision']}** · vol regime **{h['regime']}** "
                f"(risk ×{h['risk_multiplier']}) · {h['participation']} · breadth {h['breadth_pct']} · "
                f"A/D {h['ad_ratio']} · divergence {h['divergence']}")
    if h["reasons"]:
        st.caption("Reason codes: " + ", ".join(h["reasons"]))
    cols = st.columns(len(v["kpis"]))
    for c, (label, val) in zip(cols, v["kpis"]):
        c.metric(label, val)
    a, b = st.columns(2)
    with a:
        st.markdown("**Market breadth**")
        for c, (label, val) in zip(st.columns(3), v["mix"]):
            c.metric(label, val)
        if v["short_term"]:
            st.dataframe(v["short_term"], hide_index=True, width="stretch")
    with b:
        st.markdown("**Recommended portfolio actions**")
        for c, (label, val) in zip(st.columns(3), v["actions"]):
            c.metric(label, val)
        st.dataframe([{"Capital / risk": k, "₹": "—" if x is None else f"{float(x):,.2f}"} for k, x in v["capital"]],
                     hide_index=True, width="stretch")
    if v["warnings"]:
        st.warning("Concentration: " + "; ".join(v["warnings"]))
    if v["flags"]:
        st.caption("Data flags: " + ", ".join(v["flags"]))
    t1, t2, t3, t4 = st.tabs(["Candidates", "Sectors", "Volatility", "Historical"])
    with t1:
        st.dataframe(v["candidates"] or [{"info": "No candidates in md:ranking:latest:*"}], hide_index=True,
                     width="stretch")
    with t2:
        st.dataframe(v["sectors"] or [{"info": "No fresh sector data"}], hide_index=True, width="stretch")
    with t3:
        st.dataframe(v["vol_components"] or [{"info": "No md:vol:regime:latest yet"}], hide_index=True,
                     width="stretch")
    with t4:
        st.json(v["historical"])
