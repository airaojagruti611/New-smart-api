#!/usr/bin/env python3
"""
backtest/daily_report.py — results of a paper-trading day (Option 1) or a replay (Option 2).

Sources (read-only):
  --day YYYY-MM-DD            the live data lake (angel_md_redis/data_lake, paper forward test)
  --redis-url URL             a replay Redis (run_replay.sh calls this before tearing it down)

Writes to --out (default backtest/reports/<day>/): journal.csv, icare.csv, exec.csv,
summary.json, report.md — and prints the report.

What it answers:
  * closed trades: count, win rate, net / gross P&L, charges, by exit reason
  * ICARE: approvals vs rejections, top reject reasons
  * the SHADOW gates (what would have happened in enforce mode), each split into
    "would block / reduce" vs "would allow" with the trades' actual results:
      momentum shortlist   ICARE flags momentum_shadow:*
      deploy budget        ICARE flag DEPLOY_BUDGET_SHADOW
      score allocation     ICARE flags SCORE_ALLOC_SHADOW*
      slippage gate        executor VALIDATED.slippage_gate.decision
    If the "would block" group lost money and the "allow" group made money, enforcing helps.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from collections import Counter
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_LAKE = ROOT / "angel_md_redis" / "data_lake"
STREAMS = {"journal": "md:journal", "icare": "md:icare", "exec": "md:exec"}


# ── loading ───────────────────────────────────────────────────────────────

def expand_days(lake: Path, specs: List[str]) -> List[str]:
    """'2026-12-01' or a range '2026-12-01..2026-12-19' (recorded journal days inside it)."""
    have = sorted(p.name[3:] for p in (lake / "stream=md_journal").glob("dt=*"))
    days: List[str] = []
    for s in specs:
        if ".." in s:
            lo, hi = s.split("..", 1)
            days += [d for d in have if lo <= d <= hi]
        else:
            days.append(s)
    return sorted(set(days))


def load_lake(lake: Path, days: List[str]) -> Dict[str, pd.DataFrame]:
    out = {}
    for name, stream in STREAMS.items():
        files = [f for day in days for f in glob.glob(
            str(lake / f"stream={stream.replace(':', '_')}" / f"dt={day}" / "**" / "*.parquet"), recursive=True)
            if os.path.getsize(f) > 0]
        out[name] = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True) if files else pd.DataFrame()
    return out


def load_redis(url: str, page: int = 10_000) -> Dict[str, pd.DataFrame]:
    import redis
    r = redis.from_url(url, decode_responses=True)
    out = {}
    for name, stream in STREAMS.items():
        rows, lo = [], "-"
        while True:
            batch = r.xrange(stream, min=lo, max="+", count=page)
            rows += [dict(f, _redis_id=i) for i, f in batch]
            if len(batch) < page:
                break
            lo = "(" + batch[-1][0]
        out[name] = pd.DataFrame(rows)
    return out


# ── helpers ───────────────────────────────────────────────────────────────

def _num(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce")


def _jlist(v) -> List[str]:
    if isinstance(v, list):
        return [str(x) for x in v]
    try:
        x = json.loads(v) if isinstance(v, str) and v.strip() else []
    except Exception:
        return []
    return [str(i) for i in x] if isinstance(x, list) else []


def _jdict(v) -> dict:
    if isinstance(v, dict):
        return v
    try:
        x = json.loads(v) if isinstance(v, str) and v.strip() else {}
    except Exception:
        return {}
    return x if isinstance(x, dict) else {}


def trade_stats(t: pd.DataFrame) -> dict:
    if t is None or t.empty:
        return {"trades": 0}
    pnl = _num(t["pnl"]).fillna(0.0)
    out = {"trades": int(len(t)), "wins": int((pnl > 0).sum()), "win_rate_pct": round(float((pnl > 0).mean() * 100), 1),
           "net_pnl": round(float(pnl.sum()), 2), "avg_pnl": round(float(pnl.mean()), 2)}
    if "gross_pnl" in t:
        out["gross_pnl"] = round(float(_num(t["gross_pnl"]).fillna(0).sum()), 2)
    if "charges" in t:
        out["charges"] = round(float(_num(t["charges"]).fillna(0).sum()), 2)
    return out


# ── analysis ──────────────────────────────────────────────────────────────

def attach_icare_flags(journal: pd.DataFrame, icare: pd.DataFrame) -> pd.DataFrame:
    """Each trade gets the flags of the latest APPROVED ICARE message for its contract at or before entry."""
    j = journal.copy()
    j["_flags"] = [[] for _ in range(len(j))]
    if icare is None or icare.empty or j.empty:
        return j
    ap = icare[icare.get("status", pd.Series(dtype=str)).astype(str) == "APPROVED"].copy()
    if ap.empty:
        return j
    ap["_t"] = _num(ap["ts_ms"])
    j["_t"] = _num(j["entry_ts_ms"])
    flags = []
    for sym, t in zip(j["tradingsymbol"].astype(str), j["_t"]):
        cand = ap[(ap["tradingsymbol"].astype(str) == sym) & (ap["_t"] <= t + 1000)]
        flags.append(_jlist(cand.sort_values("_t").iloc[-1]["flags"]) if not cand.empty else [])
    j["_flags"] = flags
    return j.drop(columns=["_t"])


def attach_slippage_gate(journal: pd.DataFrame, exec_df: pd.DataFrame) -> pd.DataFrame:
    j = journal.copy()
    j["_slip_decision"] = ""
    if exec_df is None or exec_df.empty or "event" not in exec_df or "exec_trade_id" not in j:
        return j
    v = exec_df[exec_df["event"].astype(str) == "VALIDATED"]
    dec = {str(r["trade_id"]): str(_jdict(r.get("slippage_gate")).get("decision") or "")
           for _, r in v.iterrows() if "slippage_gate" in v.columns}
    j["_slip_decision"] = [dec.get(str(t), "") for t in j["exec_trade_id"]]
    return j


SLIP_BLOCK = {"REJECT", "WAIT_FOR_FRESH_QUOTE"}
SLIP_REDUCE = {"REDUCE_QUANTITY", "REDUCE_OR_WAIT"}


def shadow_groups(j: pd.DataFrame) -> Dict[str, Dict[str, dict]]:
    """gate -> {would_block / would_reduce / allow: trade stats}."""
    if j.empty:
        return {}
    has = lambda pred: j["_flags"].map(lambda fl: any(pred(f) for f in fl))
    gates = {
        "momentum_shortlist": has(lambda f: f.startswith("momentum_shadow:")),
        "deploy_budget": has(lambda f: f == "DEPLOY_BUDGET_SHADOW"),
        "score_allocation": has(lambda f: f.startswith("SCORE_ALLOC_SHADOW")),
    }
    out: Dict[str, Dict[str, dict]] = {}
    for name, mask in gates.items():
        label = "would_block" if name == "momentum_shortlist" else "would_reduce_or_block"
        out[name] = {label: trade_stats(j[mask]), "allow": trade_stats(j[~mask])}
    if "_slip_decision" in j and (j["_slip_decision"] != "").any():
        d = j["_slip_decision"]
        out["slippage_gate"] = {"would_block": trade_stats(j[d.isin(SLIP_BLOCK)]),
                                "would_reduce": trade_stats(j[d.isin(SLIP_REDUCE)]),
                                "allow": trade_stats(j[~d.isin(SLIP_BLOCK | SLIP_REDUCE) & (d != "")]),
                                "not_evaluated": trade_stats(j[d == ""])}
    return out


def icare_summary(icare: pd.DataFrame) -> dict:
    if icare is None or icare.empty:
        return {"messages": 0}
    st = icare.get("status", pd.Series(dtype=str)).astype(str)
    reasons: Counter = Counter()
    flags: Counter = Counter()
    for _, r in icare.iterrows():
        if str(r.get("status")) == "REJECTED":
            reasons.update(_jlist(r.get("reasons")))
        flags.update(f for f in _jlist(r.get("flags"))
                     if f.startswith(("momentum_shadow", "DEPLOY_BUDGET", "SCORE_ALLOC", "ACCOUNT_")))
    return {"messages": int(len(icare)), "approved": int((st == "APPROVED").sum()),
            "rejected": int((st == "REJECTED").sum()),
            "top_reject_reasons": dict(reasons.most_common(12)), "shadow_flags": dict(flags.most_common())}


def build_summary(data: Dict[str, pd.DataFrame], label: str) -> dict:
    j = data.get("journal", pd.DataFrame())
    if not j.empty and "pnl" in j:
        j = j.copy()
        j = attach_slippage_gate(attach_icare_flags(j, data.get("icare")), data.get("exec"))
    by_exit = {}
    if not j.empty and "exit_reason" in j:
        by_exit = {str(k): trade_stats(g) for k, g in j.groupby("exit_reason")}
    return {"source": label, "trades": trade_stats(j), "by_exit_reason": by_exit,
            "icare": icare_summary(data.get("icare")), "shadow_gates": shadow_groups(j) if not j.empty else {}}


def render(s: dict) -> str:
    t = s["trades"]
    lines = [f"# Option Rider results — {s['source']}", ""]
    if not t.get("trades"):
        lines.append("No closed trades.")
    else:
        lines += [f"Trades **{t['trades']}** · win rate **{t['win_rate_pct']}%** · net P&L **₹{t['net_pnl']:,}** "
                  f"(gross ₹{t.get('gross_pnl', 0):,}, charges ₹{t.get('charges', 0):,}) · avg ₹{t['avg_pnl']:,}", ""]
        lines += ["| Exit reason | Trades | Win % | Net P&L |", "|---|---|---|---|"]
        lines += [f"| {k} | {v['trades']} | {v.get('win_rate_pct', 0)} | {v.get('net_pnl', 0):,} |"
                  for k, v in s["by_exit_reason"].items()]
    ic = s["icare"]
    lines += ["", f"ICARE: {ic.get('approved', 0)} approved / {ic.get('rejected', 0)} rejected "
                  f"of {ic.get('messages', 0)} sized signals", ""]
    if ic.get("top_reject_reasons"):
        lines += ["Top reject reasons: " + ", ".join(f"{k} ({v})" for k, v in ic["top_reject_reasons"].items()), ""]
    if s["shadow_gates"]:
        lines += ["## Shadow gates — what enforce mode would have changed", "",
                  "| Gate | Group | Trades | Win % | Net P&L |", "|---|---|---|---|---|"]
        for gate, groups in s["shadow_gates"].items():
            for g, v in groups.items():
                lines.append(f"| {gate} | {g} | {v.get('trades', 0)} | {v.get('win_rate_pct', '-')} | "
                             f"{v.get('net_pnl', 0):,} |")
        lines += ["", "Enforce a gate only when its block/reduce group loses and its allow group earns, "
                      "over enough trades (20+)."]
    return "\n".join(lines) + "\n"


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Paper / replay day report")
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--day", nargs="+", help="YYYY-MM-DD ... or FROM..TO from the data lake (paper forward test)")
    src.add_argument("--redis-url", help="a replay Redis")
    ap.add_argument("--data-lake", default=str(DEFAULT_LAKE))
    ap.add_argument("--label", default="", help="report title (default: the day / URL)")
    ap.add_argument("--out", default="", help="output folder (default backtest/reports/<day or replay>)")
    a = ap.parse_args(argv)

    if a.day:
        days = expand_days(Path(a.data_lake), a.day)
        if not days:
            raise SystemExit(f"No recorded journal days match {a.day}")
        tag = days[0] if len(days) == 1 else f"{days[0]}..{days[-1]}"
        data, label = load_lake(Path(a.data_lake), days), a.label or f"paper {tag} ({len(days)} days)"
        out = Path(a.out or ROOT / "backtest" / "reports" / tag)
    else:
        data, label = load_redis(a.redis_url), a.label or f"replay {a.redis_url}"
        out = Path(a.out or ROOT / "backtest" / "reports" / "replay")
    out.mkdir(parents=True, exist_ok=True)
    for name, df in data.items():
        df.to_csv(out / f"{name}.csv", index=False)
    s = build_summary(data, label)
    (out / "summary.json").write_text(json.dumps(s, indent=1, default=str), encoding="utf-8")
    md = render(s)
    (out / "report.md").write_text(md, encoding="utf-8")
    print(md)
    print(f"Written to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
