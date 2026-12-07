"""
Backtest evidence store (JOURNAL_FYERS_TEST_PLAN.md G7): the live Module 20 JournalDB schema in a
SEPARATE SQLite file, so backtest rows can never be mistaken for live trades.

  model_versions               one row per run (kind EXIT_REPLAY_BACKTEST, settings, periods, manifest)
  parameter_recommendations    one row per entry scope x bucket x candidate vs the live baseline
                               (development verdict + final-period confirmation; applied = 0 by schema)
  counterfactual_exit_results  AGGREGATES per entry scope x bucket x rule (trade_id 'AGG|scope|bucket',
                               flags AGGREGATE, legs_json = the full probability estimate)
  journal_data_quality         Fyers coverage issues per symbol (reports/fyers_quality.csv) + run notes
Per-trade rows stay in Parquet (data/labels/...); evidence_json.evidence_ref points at them.
The file is rebuilt every run (it holds the LATEST run); data/runs/<run_id>/ keeps each run's manifest.
"""

from __future__ import annotations

import math
import os
from pathlib import Path
from typing import Iterable, Mapping, Optional, Sequence

import pandas as pd

from app.journal_engine.database import JournalDB

SOURCE = "FYERS_BACKTEST"
KIND = "EXIT_REPLAY_BACKTEST"


def _clean(v):
    if isinstance(v, float) and not math.isfinite(v):
        return None
    return v


def dq_rows(quality: Optional[pd.DataFrame]) -> Iterable[tuple]:
    """(symbol, check, severity, detail) from reports/fyers_quality.csv."""
    if quality is None or quality.empty:
        return
    for r in quality.to_dict("records"):
        sym = str(r.get("symbol"))
        exp = pd.to_numeric(r.get("opt_expiries"), errors="coerce")
        if pd.isna(exp) or exp == 0:
            yield sym, "NO_OPTIONS", "WARN", "no Fyers option files: exit rules not tested on this stock"
        short = pd.to_numeric(r.get("eq_short_days"), errors="coerce")
        if pd.notna(short) and short > 0:
            yield sym, "SHORT_SESSIONS", "INFO", f"{int(short)} equity days with missing minutes"
        traded = pd.to_numeric(r.get("opt_traded_pct"), errors="coerce")
        if pd.notna(traded) and traded < 60:
            yield sym, "OPTION_BARS_UNTRADED", "INFO", f"only {traded:.0f}% of option minutes traded (rest dropped)"
        gm = pd.to_numeric(r.get("opt_greeks_missing_pct"), errors="coerce")
        if pd.notna(gm) and gm > 10:
            yield sym, "GREEKS_MISSING", "WARN", f"{gm:.0f}% of option rows without greeks"


def write(path: Path, run: Mapping, verdicts: Sequence[dict], estimates: Sequence[dict],
          quality: Optional[pd.DataFrame], notes: Sequence[str], policies: Mapping[str, dict]) -> dict:
    """Rebuild the evidence file. Returns row counts."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    for p in (tmp, Path(str(tmp) + "-wal"), Path(str(tmp) + "-shm")):
        if p.exists():
            p.unlink()
    db = JournalDB(str(tmp))
    now = int(run["created_ms"])
    version = f"{KIND}-{run['run_id']}"
    db.add_model_version({"version_id": version, "kind": KIND, "created_ms": now,
                          "features_json": {"bucket_fields": list(run["bucket_fields"])},
                          "config_json": run["settings"], "dataset_json": run["dataset"],
                          "metrics_json": run.get("summary", {})})
    ref = {"run_id": run["run_id"], "manifest": run["manifest_path"], "labels": "data/labels/labels.parquet",
           "results": "data/labels/parts/symbol=*/results.parquet", "prob": "data/labels/parts/symbol=*/prob.parquet"}
    n_rec = 0
    for v in verdicts:
        rec_id = f"BT|{run['run_id']}|{v['entry_scope']}|{v['bucket']}|{v['candidate']}"
        evidence = {k: v.get(k) for k in ("walk_forward", "holdout_metrics", "train_metrics", "uncertainty",
                                          "drawdown_ok", "train_n", "dev_status", "final")}
        evidence.update(source=SOURCE, evidence_ref=ref, entry_scope=v["entry_scope"], bucket=v["bucket"])
        db.save_recommendation({
            "rec_id": rec_id, "created_ms": now, "updated_ms": now, "scope": f"{v['entry_scope']}|{v['bucket']}",
            "candidate": v["candidate"], "baseline": v["baseline"],
            "candidate_policy_json": policies.get(v["candidate"], {}),
            "baseline_policy_json": policies.get(v["baseline"], {}),
            "status": v["status"], "action": v["action"], "evidence_strength": v["evidence_strength"],
            "sample_size": v["sample_size"], "holdout_n": v["holdout_n"],
            "expected_net_benefit_pct": _clean(v.get("expected_net_benefit_pct")),
            "drawdown_impact_pct": _clean(v.get("drawdown_impact_pct")), "model_version": version,
            "evidence_json": evidence, "text": v["text"],
            "history_json": [{"from": None, "to": v["status"], "by": SOURCE, "ts_ms": now,
                              "note": f"development {v.get('dev_status')}; final {(v.get('final') or {}).get('result')}"}],
        })
        n_rec += 1
    n_agg = 0
    for e in estimates:
        db.add_counterfactual({
            "trade_id": f"AGG|{e['entry_scope']}|{e['bucket']}", "policy": e["policy"],
            "policy_json": policies.get(e["policy"], {}), "computed_ms": now,
            "entry_ts_ms": e.get("first_entry_ts_ms"), "exit_ts_ms": e.get("last_entry_ts_ms"),
            "net_pnl": _clean(e.get("expected_net_pnl")), "net_pct": _clean(e.get("expected_net_pct")),
            "censored": e.get("censored"), "flags": "AGGREGATE", "regime": e["bucket"],
            "legs_json": {k: _clean(x) for k, x in e.items()}, "hypothetical": 1})
        n_agg += 1
    n_dq = 0
    for sym, check, sev, detail in dq_rows(quality):
        db.add_dq(f"SYMBOL|{sym}", check, sev, detail, None, now)
        n_dq += 1
    for note in notes:
        db.add_dq(None, "RUN_NOTE", "INFO", note, None, now)
        n_dq += 1
    db.close()
    os.replace(tmp, path)
    for suffix in ("-wal", "-shm"):
        side = Path(str(tmp) + suffix)
        if side.exists():
            side.unlink()
    return {"model_versions": 1, "parameter_recommendations": n_rec, "counterfactual_exit_results": n_agg,
            "journal_data_quality": n_dq}
