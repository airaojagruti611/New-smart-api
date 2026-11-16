"""
Module 20 journal-engine settings (env-driven; kept out of app/config.py on purpose).

Env (all optional):
  JE_DB_PATH               SQLite file                  (data_lake/journal/trade_journal.sqlite3)
  JE_SNAPSHOT_SEC          snapshot interval, seconds   (2; the feed is ~1 s at best)
  JE_POST_EXIT_MIN         post-exit observation window (30 min; never past JE_POST_EXIT_EOD_HHMM)
  JE_POST_EXIT_EOD_HHMM    last post-exit observation   (15:29 IST)
  JE_MAX_QUOTE_AGE_SEC     older quote = stale snapshot (30)
  JE_GAP_SEC               snapshot gap logged as DQ    (10)
  JE_MILESTONES            premium-return milestones %  (20,40,60,100)
  JE_MIN_SAMPLES           sample-size guard for probabilities / buckets (30)
  JE_MIN_HOLDOUT           out-of-sample trades a recommendation needs (30)
  JE_HOLDOUT_FRAC          chronological holdout share  (0.3)
  JE_WF_FOLDS              walk-forward folds           (4)
  JE_MIN_BENEFIT_PCT       net expectancy edge per trade, % of premium (0.5)
  JE_MAX_DD_WORSEN_PCT     allowed drawdown deterioration vs baseline, % (10)
  JE_EXIT_SLIPPAGE_PCT     replay stop-fill haircut below the observed bid, % (0.5)
  JE_POLICIES              candidate policies "NAME:sl%:trail%:activate%[:target%]" separated by ';'
                           (default A_SL10_TSL8 and B_SL10_TSL12 = the spec example, immediate trail)
  JE_BASELINE_POLICY       policy the others are compared against (first policy)
  JE_PROFIT_LOCK_ENABLED   add the profit-lock + runner policy to replays (0 = off; never live)
  JE_PL_TRIGGER_PCT / JE_PL_LOCK_TRAIL_PCT / JE_PL_RUNNER_TRAIL_PCT / JE_PL_LOCK_FRACTION
                           profit-lock policy (40 / 8 / 12 / 0.5)
  JE_CONTEXT_FIELDS        entry-context fields for conditional buckets (market_phase,regime)
  JE_STRATEGY_VERSION      strategy version stamped on every trade (git HEAD when unset)
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Tuple


def _floats(raw: str, default: Tuple[float, ...]) -> Tuple[float, ...]:
    try:
        vals = tuple(float(x) for x in raw.split(",") if x.strip())
        return vals or default
    except ValueError:
        return default


@dataclass(frozen=True)
class EngineConfig:
    db_path: str = "data_lake/journal/trade_journal.sqlite3"
    snapshot_sec: float = 2.0
    post_exit_min: float = 30.0
    post_exit_eod_hhmm: str = "15:29"
    max_quote_age_sec: float = 30.0
    gap_sec: float = 10.0
    milestones: Tuple[float, ...] = (20.0, 40.0, 60.0, 100.0)
    min_samples: int = 30
    min_holdout: int = 30
    holdout_frac: float = 0.3
    wf_folds: int = 4
    min_benefit_pct: float = 0.5
    max_dd_worsen_pct: float = 10.0
    exit_slippage_pct: float = 0.5
    policies: str = "A_SL10_TSL8:10:8:0;B_SL10_TSL12:10:12:0"
    baseline_policy: str = ""
    profit_lock_enabled: bool = False
    pl_trigger_pct: float = 40.0
    pl_lock_trail_pct: float = 8.0
    pl_runner_trail_pct: float = 12.0
    pl_lock_fraction: float = 0.5
    context_fields: Tuple[str, ...] = field(default=("market_phase", "regime"))
    strategy_version: str = ""


def from_env() -> EngineConfig:
    d = EngineConfig()
    g = os.getenv
    return EngineConfig(
        db_path=g("JE_DB_PATH", d.db_path),
        snapshot_sec=float(g("JE_SNAPSHOT_SEC", d.snapshot_sec)),
        post_exit_min=float(g("JE_POST_EXIT_MIN", d.post_exit_min)),
        post_exit_eod_hhmm=g("JE_POST_EXIT_EOD_HHMM", d.post_exit_eod_hhmm),
        max_quote_age_sec=float(g("JE_MAX_QUOTE_AGE_SEC", d.max_quote_age_sec)),
        gap_sec=float(g("JE_GAP_SEC", d.gap_sec)),
        milestones=_floats(g("JE_MILESTONES", ""), d.milestones),
        min_samples=int(g("JE_MIN_SAMPLES", d.min_samples)),
        min_holdout=int(g("JE_MIN_HOLDOUT", d.min_holdout)),
        holdout_frac=float(g("JE_HOLDOUT_FRAC", d.holdout_frac)),
        wf_folds=int(g("JE_WF_FOLDS", d.wf_folds)),
        min_benefit_pct=float(g("JE_MIN_BENEFIT_PCT", d.min_benefit_pct)),
        max_dd_worsen_pct=float(g("JE_MAX_DD_WORSEN_PCT", d.max_dd_worsen_pct)),
        exit_slippage_pct=float(g("JE_EXIT_SLIPPAGE_PCT", d.exit_slippage_pct)),
        policies=g("JE_POLICIES", d.policies),
        baseline_policy=g("JE_BASELINE_POLICY", d.baseline_policy),
        profit_lock_enabled=g("JE_PROFIT_LOCK_ENABLED", "0") == "1",
        pl_trigger_pct=float(g("JE_PL_TRIGGER_PCT", d.pl_trigger_pct)),
        pl_lock_trail_pct=float(g("JE_PL_LOCK_TRAIL_PCT", d.pl_lock_trail_pct)),
        pl_runner_trail_pct=float(g("JE_PL_RUNNER_TRAIL_PCT", d.pl_runner_trail_pct)),
        pl_lock_fraction=float(g("JE_PL_LOCK_FRACTION", d.pl_lock_fraction)),
        context_fields=tuple(x.strip() for x in g("JE_CONTEXT_FIELDS", ",".join(d.context_fields)).split(",")
                             if x.strip()),
        strategy_version=g("JE_STRATEGY_VERSION", d.strategy_version),
    )
