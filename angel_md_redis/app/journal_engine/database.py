"""
Historical trade database for Module 20 (spec §7). SQLite (stdlib) — the repo has no
other database; the file lives under data_lake/ (JE_DB_PATH) and stays locally
accessible; export_csv() dumps every table for Excel / pandas.

Tables
  trades                       one row per trade lifecycle (partial fills / exits roll up here)
  trade_events                 signal, entry decision, fill, TSL adjustment (prev -> new stop,
                               reason, trigger data), exit request, exit fill, close
  trade_market_snapshots       timestamped market + option observations; APPEND-ONLY (triggers
                               refuse UPDATE / DELETE so later data can never be written back)
  trade_parameters             strategy / risk / TSL settings and versions as they were at entry
  trade_outcomes               net P&L, excursions with timestamps, post-exit window, labels
  counterfactual_exit_results  replay of each candidate exit policy (HYPOTHETICAL)
  ai_predictions               out-of-sample probabilities stored at entry, scored at close
  model_versions               model kind, features, config, training dataset reference
  parameter_recommendations    evidence, validation, status history, approval (applied is
                               constrained to 0: nothing is auto-applied)
  journal_data_quality         missing / stale snapshots, duplicates, reconstruction issues

Times are epoch milliseconds UTC (ts_ms) plus an ISO-8601 UTC string where useful; the
dashboard / reports convert to IST.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import os
import sqlite3
from typing import Dict, Iterable, List, Optional

from .path import SNAPSHOT_COLUMNS

_SNAP_TYPES = {c: "TEXT" if c in ("bid_depth5", "ask_depth5", "greeks_phase", "oi_buildup", "und_oi_buildup",
                                  "em_direction", "st_bias", "imbalance", "regime", "trend_strength") else "REAL"
               for c in SNAPSHOT_COLUMNS}

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS trades (
  trade_id TEXT PRIMARY KEY, symbol TEXT, tradingsymbol TEXT, side TEXT, strike REAL, expiry TEXT,
  lot_size REAL, lots INTEGER, qty REAL, entry_ts_ms INTEGER, entry_ts_utc TEXT, entry_premium REAL,
  sl_premium REAL, target_premium REAL, time_stop_ms INTEGER, exec_mode TEXT, status TEXT,
  exit_ts_ms INTEGER, exit_ts_utc TEXT, exit_premium REAL, exit_qty REAL, exit_reason TEXT, holding_sec REAL,
  signal_id TEXT, order_ids TEXT, chain_id TEXT, parent_trade_id TEXT, reentry_no INTEGER,
  strategy_version TEXT, model_version TEXT, regime TEXT, context_json TEXT,
  post_exit_until_ms INTEGER, finalized_ms INTEGER, learning_ok INTEGER, created_ms INTEGER, updated_ms INTEGER
);
CREATE INDEX IF NOT EXISTS ix_trades_status ON trades(status);
CREATE INDEX IF NOT EXISTS ix_trades_entry ON trades(entry_ts_ms);

CREATE TABLE IF NOT EXISTS trade_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT, trade_id TEXT, ts_ms INTEGER, ts_utc TEXT, event_type TEXT,
  source TEXT, ref_id TEXT, tradingsymbol TEXT, payload_json TEXT, recorded_ms INTEGER
);
CREATE INDEX IF NOT EXISTS ix_events_trade ON trade_events(trade_id, ts_ms);
CREATE UNIQUE INDEX IF NOT EXISTS ux_events_ref ON trade_events(trade_id, event_type, source, ref_id)
  WHERE ref_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS trade_market_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT, trade_id TEXT, tradingsymbol TEXT, ts_ms INTEGER, phase TEXT,
  {", ".join(f"{c} {t}" for c, t in _SNAP_TYPES.items())}, extra_json TEXT
);
CREATE INDEX IF NOT EXISTS ix_snap_trade ON trade_market_snapshots(trade_id, ts_ms);
CREATE TRIGGER IF NOT EXISTS tr_snap_no_update BEFORE UPDATE ON trade_market_snapshots
  BEGIN SELECT RAISE(ABORT, 'trade_market_snapshots is append-only'); END;
CREATE TRIGGER IF NOT EXISTS tr_snap_no_delete BEFORE DELETE ON trade_market_snapshots
  BEGIN SELECT RAISE(ABORT, 'trade_market_snapshots is append-only'); END;

CREATE TABLE IF NOT EXISTS trade_parameters (
  trade_id TEXT PRIMARY KEY, captured_ms INTEGER, sl_premium REAL, target_premium REAL, time_stop_ms INTEGER,
  tsl_mode TEXT, tsl_rule TEXT, strategy_version TEXT, model_versions_json TEXT, params_json TEXT
);

CREATE TABLE IF NOT EXISTS trade_outcomes (
  trade_id TEXT PRIMARY KEY, computed_ms INTEGER, exit_reason TEXT, gross_pnl REAL, charges REAL, net_pnl REAL,
  gross_pct REAL, net_pct REAL, win INTEGER, max_premium REAL, max_premium_ts_ms INTEGER, min_premium REAL,
  min_premium_ts_ms INTEGER, mfe_pct REAL, mae_pct REAL, time_to_mfe_sec REAL, time_to_mae_sec REAL,
  mfe_capture REAL, giveback_pct REAL, post_exit_available INTEGER, post_exit_max REAL, post_exit_max_ts_ms INTEGER,
  post_exit_min REAL, missed_upside_pct REAL, outcome_label TEXT, labels_json TEXT, post_exit_json TEXT,
  dq_issues INTEGER
);

CREATE TABLE IF NOT EXISTS counterfactual_exit_results (
  id INTEGER PRIMARY KEY AUTOINCREMENT, trade_id TEXT, policy TEXT, policy_json TEXT, computed_ms INTEGER,
  entry_ts_ms INTEGER, exit_px REAL, exit_ts_ms INTEGER, exit_reason TEXT, gross_pnl REAL, costs REAL,
  net_pnl REAL, gross_pct REAL, net_pct REAL, mfe_held_pct REAL, path_max_pct REAL, capture_ratio REAL,
  censored INTEGER, flags TEXT, legs_json TEXT, regime TEXT, hypothetical INTEGER DEFAULT 1,
  UNIQUE(trade_id, policy)
);

CREATE TABLE IF NOT EXISTS ai_predictions (
  id INTEGER PRIMARY KEY AUTOINCREMENT, trade_id TEXT, model_version TEXT, ts_ms INTEGER, policy TEXT,
  bucket TEXT, target TEXT, predicted_p REAL, n INTEGER, ci_lo REAL, ci_hi REAL, sufficient INTEGER,
  expected_net_pct REAL, outcome INTEGER, scored_ms INTEGER,
  UNIQUE(trade_id, model_version, policy, target)
);

CREATE TABLE IF NOT EXISTS model_versions (
  version_id TEXT PRIMARY KEY, kind TEXT, created_ms INTEGER, features_json TEXT, config_json TEXT,
  dataset_json TEXT, metrics_json TEXT
);

CREATE TABLE IF NOT EXISTS parameter_recommendations (
  rec_id TEXT PRIMARY KEY, created_ms INTEGER, updated_ms INTEGER, scope TEXT, candidate TEXT, baseline TEXT,
  candidate_policy_json TEXT, baseline_policy_json TEXT, status TEXT, action TEXT, evidence_strength TEXT,
  sample_size INTEGER, holdout_n INTEGER, expected_net_benefit_pct REAL, drawdown_impact_pct REAL,
  model_version TEXT, evidence_json TEXT, text TEXT, history_json TEXT, paper_started_ms INTEGER,
  approved_by TEXT, approved_ms INTEGER, approval_note TEXT, approval_override INTEGER,
  applied INTEGER DEFAULT 0 CHECK (applied = 0)
);

CREATE TABLE IF NOT EXISTS journal_data_quality (
  id INTEGER PRIMARY KEY AUTOINCREMENT, trade_id TEXT, ts_ms INTEGER, check_name TEXT, severity TEXT,
  detail TEXT, recorded_ms INTEGER
);
CREATE INDEX IF NOT EXISTS ix_dq_trade ON journal_data_quality(trade_id);
"""

TABLES = ("trades", "trade_events", "trade_market_snapshots", "trade_parameters", "trade_outcomes",
          "counterfactual_exit_results", "ai_predictions", "model_versions", "parameter_recommendations",
          "journal_data_quality")

JSON_COLS = {"context_json", "payload_json", "extra_json", "params_json", "model_versions_json", "labels_json",
             "post_exit_json", "policy_json", "legs_json", "features_json", "config_json", "dataset_json",
             "metrics_json", "candidate_policy_json", "baseline_policy_json", "evidence_json", "history_json",
             "order_ids"}


def utc_iso(ts_ms: Optional[int]) -> Optional[str]:
    if not ts_ms:
        return None
    return dt.datetime.fromtimestamp(ts_ms / 1000.0, dt.timezone.utc).isoformat(timespec="milliseconds")


def _enc(col: str, v):
    if col in JSON_COLS and v is not None and not isinstance(v, str):
        return json.dumps(v, separators=(",", ":"), default=str)
    if isinstance(v, bool):
        return int(v)
    return v


class JournalDB:
    def __init__(self, path: str):
        self.path = path
        if path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.conn = sqlite3.connect(path, timeout=30, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        if path != ":memory:":
            self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.executescript(SCHEMA)
        self._cols: Dict[str, List[str]] = {
            t: [r[1] for r in self.conn.execute(f"PRAGMA table_info({t})")] for t in TABLES}

    def close(self) -> None:
        self.conn.close()

    # ── generic ──
    def _write(self, table: str, row: dict, verb: str = "INSERT") -> int:
        cols = [c for c in self._cols[table] if c in row]
        sql = f"{verb} INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})"
        cur = self.conn.execute(sql, [_enc(c, row[c]) for c in cols])
        return cur.rowcount

    def _update(self, table: str, key: str, key_val, row: dict) -> int:
        cols = [c for c in self._cols[table] if c in row and c != key]
        if not cols:
            return 0
        sql = f"UPDATE {table} SET {', '.join(f'{c} = ?' for c in cols)} WHERE {key} = ?"
        return self.conn.execute(sql, [_enc(c, row[c]) for c in cols] + [key_val]).rowcount

    def _rows(self, sql: str, args: Iterable = ()) -> List[dict]:
        return [dict(r) for r in self.conn.execute(sql, list(args))]

    # ── trades ──
    def insert_trade(self, row: dict) -> bool:
        row = dict(row)
        row.setdefault("entry_ts_utc", utc_iso(row.get("entry_ts_ms")))
        return self._write("trades", row, "INSERT OR IGNORE") > 0

    def update_trade(self, trade_id: str, row: dict) -> None:
        row = dict(row)
        if "exit_ts_ms" in row:
            row.setdefault("exit_ts_utc", utc_iso(row.get("exit_ts_ms")))
        self._update("trades", "trade_id", trade_id, row)

    def trade(self, trade_id: str) -> Optional[dict]:
        rows = self._rows("SELECT * FROM trades WHERE trade_id = ?", [trade_id])
        return rows[0] if rows else None

    def trades_by_status(self, *statuses: str) -> List[dict]:
        q = ",".join("?" * len(statuses))
        return self._rows(f"SELECT * FROM trades WHERE status IN ({q}) ORDER BY entry_ts_ms", statuses)

    # ── events / snapshots ──
    def add_event(self, trade_id: str, ts_ms: int, event_type: str, source: str, payload: dict,
                  ref_id: Optional[str] = None, tradingsymbol: Optional[str] = None, now_ms: Optional[int] = None) -> bool:
        """False = the same (trade, type, source, ref_id) was already recorded (duplicate delivery)."""
        return self._write("trade_events", {
            "trade_id": trade_id, "ts_ms": int(ts_ms), "ts_utc": utc_iso(ts_ms), "event_type": event_type,
            "source": source, "ref_id": ref_id, "tradingsymbol": tradingsymbol, "payload_json": payload,
            "recorded_ms": now_ms or ts_ms}, "INSERT OR IGNORE") > 0

    def events(self, trade_id: str, event_type: Optional[str] = None) -> List[dict]:
        if event_type:
            return self._rows("SELECT * FROM trade_events WHERE trade_id = ? AND event_type = ? ORDER BY ts_ms, id",
                              [trade_id, event_type])
        return self._rows("SELECT * FROM trade_events WHERE trade_id = ? ORDER BY ts_ms, id", [trade_id])

    def add_snapshot(self, trade_id: str, tradingsymbol: str, row: dict, extra_json: Optional[str] = None) -> None:
        self._write("trade_market_snapshots", dict(row, trade_id=trade_id, tradingsymbol=tradingsymbol,
                                                    extra_json=extra_json))

    def snapshots(self, trade_id: str) -> List[dict]:
        return self._rows("SELECT * FROM trade_market_snapshots WHERE trade_id = ? ORDER BY ts_ms, id", [trade_id])

    # ── parameters / outcomes / counterfactuals ──
    def set_parameters(self, row: dict) -> None:
        self._write("trade_parameters", row, "INSERT OR IGNORE")      # as they were at entry: never overwritten

    def parameters(self, trade_id: str) -> Optional[dict]:
        rows = self._rows("SELECT * FROM trade_parameters WHERE trade_id = ?", [trade_id])
        return rows[0] if rows else None

    def set_outcome(self, row: dict) -> None:
        self._write("trade_outcomes", row, "INSERT OR REPLACE")

    def outcome(self, trade_id: str) -> Optional[dict]:
        rows = self._rows("SELECT * FROM trade_outcomes WHERE trade_id = ?", [trade_id])
        return rows[0] if rows else None

    def add_counterfactual(self, row: dict) -> None:
        self._write("counterfactual_exit_results", row, "INSERT OR REPLACE")

    def counterfactuals(self, trade_id: Optional[str] = None) -> List[dict]:
        if trade_id:
            return self._rows("SELECT * FROM counterfactual_exit_results WHERE trade_id = ? ORDER BY policy", [trade_id])
        return self._rows("SELECT * FROM counterfactual_exit_results ORDER BY entry_ts_ms, trade_id, policy")

    # ── predictions / models ──
    def add_prediction(self, row: dict) -> None:
        self._write("ai_predictions", row, "INSERT OR IGNORE")

    def predictions(self, trade_id: Optional[str] = None, scored: Optional[bool] = None) -> List[dict]:
        sql, args = "SELECT * FROM ai_predictions WHERE 1=1", []
        if trade_id:
            sql += " AND trade_id = ?"
            args.append(trade_id)
        if scored is True:
            sql += " AND outcome IS NOT NULL"
        elif scored is False:
            sql += " AND outcome IS NULL"
        return self._rows(sql + " ORDER BY ts_ms, id", args)

    def score_prediction(self, pred_id: int, outcome: int, now_ms: int) -> None:
        self.conn.execute("UPDATE ai_predictions SET outcome = ?, scored_ms = ? WHERE id = ?", [outcome, now_ms, pred_id])

    def add_model_version(self, row: dict) -> bool:
        return self._write("model_versions", row, "INSERT OR IGNORE") > 0

    def update_model_metrics(self, version_id: str, metrics: dict) -> None:
        self._update("model_versions", "version_id", version_id, {"metrics_json": metrics})

    # ── recommendations ──
    def save_recommendation(self, row: dict) -> None:
        self._write("parameter_recommendations", dict(row, applied=0), "INSERT OR REPLACE")

    def recommendation(self, rec_id: str) -> Optional[dict]:
        rows = self._rows("SELECT * FROM parameter_recommendations WHERE rec_id = ?", [rec_id])
        return _decode(rows[0]) if rows else None

    def recommendations(self, status: Optional[str] = None) -> List[dict]:
        if status:
            rows = self._rows("SELECT * FROM parameter_recommendations WHERE status = ? ORDER BY created_ms", [status])
        else:
            rows = self._rows("SELECT * FROM parameter_recommendations ORDER BY created_ms")
        return [_decode(r) for r in rows]

    # ── data quality ──
    def add_dq(self, trade_id: Optional[str], check: str, severity: str, detail: str,
               ts_ms: Optional[int], now_ms: int) -> None:
        self._write("journal_data_quality", {"trade_id": trade_id, "ts_ms": ts_ms, "check_name": check,
                                             "severity": severity, "detail": detail, "recorded_ms": now_ms})

    def dq(self, trade_id: Optional[str] = None) -> List[dict]:
        if trade_id:
            return self._rows("SELECT * FROM journal_data_quality WHERE trade_id = ? ORDER BY id", [trade_id])
        return self._rows("SELECT * FROM journal_data_quality ORDER BY id")

    # ── export ──
    def export_csv(self, out_dir: str) -> Dict[str, int]:
        os.makedirs(out_dir, exist_ok=True)
        counts = {}
        for t in TABLES:
            cur = self.conn.execute(f"SELECT * FROM {t}")
            cols = [d[0] for d in cur.description]
            n = 0
            with open(os.path.join(out_dir, f"{t}.csv"), "w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(cols)
                for r in cur:
                    w.writerow(list(r))
                    n += 1
            counts[t] = n
        return counts


def _decode(row: dict) -> dict:
    out = dict(row)
    for k, v in row.items():
        if k in JSON_COLS and isinstance(v, str) and v[:1] in "[{":
            try:
                out[k] = json.loads(v)
            except ValueError:
                pass
    return out


def decode(row: dict) -> dict:
    return _decode(row)
