"""
Backtest evidence (JOURNAL_FYERS_TEST_PLAN.md step 7): read the Fyers exit-learning results that
scenario_lab/phase2b_exit_learning.py wrote in the journal's own schema, in a SEPARATE file
(default data_lake/journal/backtest_evidence.sqlite3, JE_BACKTEST_EVIDENCE).

Opened READ-ONLY (sqlite URI mode=ro): nothing here can write to it, and nothing from it is ever
copied into the live trade_journal.sqlite3 or its learning. Every row is labelled
BACKTEST_EVIDENCE: prior evidence shown beside live evidence, never a live recommendation, never
applied. A backtest VALIDATED rule still has to earn its place in live paper trading.
"""

from __future__ import annotations

import os
import sqlite3
from typing import Dict, List, Optional

from .database import decode

LABEL = "BACKTEST_EVIDENCE"


def default_path(live_db_path: str) -> str:
    return os.getenv("JE_BACKTEST_EVIDENCE") or os.path.join(os.path.dirname(os.path.abspath(live_db_path)),
                                                             "backtest_evidence.sqlite3")


def load(path: str, status: Optional[str] = None) -> Dict[str, object]:
    """{available, path, run, recommendations, counts}. available=False when the file is missing."""
    if not path or not os.path.exists(path):
        return {"available": False, "path": path, "label": LABEL}
    con = sqlite3.connect(f"file:{os.path.abspath(path)}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    try:
        run = [decode(dict(r)) for r in con.execute("SELECT * FROM model_versions ORDER BY created_ms DESC LIMIT 1")]
        sql, args = "SELECT * FROM parameter_recommendations", []
        if status:
            sql, args = sql + " WHERE status = ?", [status]
        recs: List[dict] = [dict(decode(dict(r)), label=LABEL)
                            for r in con.execute(sql + " ORDER BY expected_net_benefit_pct DESC", args)]
        counts = {r[0]: r[1] for r in con.execute(
            "SELECT status, COUNT(*) FROM parameter_recommendations GROUP BY status")}
    finally:
        con.close()
    return {"available": True, "path": path, "label": LABEL, "run": run[0] if run else None,
            "recommendations": recs, "counts": counts}


def render(ev: Dict[str, object], limit: int = 20) -> str:
    if not ev.get("available"):
        return (f"no backtest evidence at {ev.get('path')} (copy scenario_lab/reports/backtest_evidence.sqlite3 "
                f"there, or set JE_BACKTEST_EVIDENCE)")
    run = ev.get("run") or {}
    ds = run.get("dataset_json") or {}
    lines = [f"{LABEL} (read-only, never applied) {ev['path']}",
             f"  run {run.get('version_id')}  entries {ds.get('entries')}  {ds.get('first_date')}..{ds.get('last_date')}"
             f"  final period from {ds.get('final_from')}",
             "  status counts: " + ", ".join(f"{k} {v}" for k, v in sorted((ev.get("counts") or {}).items()))]
    for rec in list(ev.get("recommendations") or [])[:limit]:
        lines.append(f"  [{LABEL}] {rec['status']:<22} {rec['scope']:<32} {rec['candidate']} vs {rec['baseline']} "
                     f"benefit={rec['expected_net_benefit_pct']} holdout={rec['holdout_n']}")
        lines.append(f"      {rec['text']}")
    return "\n".join(lines)
