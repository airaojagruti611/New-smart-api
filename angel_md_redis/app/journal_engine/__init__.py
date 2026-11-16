"""
app/journal_engine
──────────────────
Module 20 (spec: "AI-Driven Trade Journal Engine") — the evidence + learning layer
that sits on top of the paper / live trade journal (run_trade_journal.py, Module 22).

  path.py            premium path, snapshots "as known then", excursions with timestamps,
                     post-exit observation window
  database.py        SQLite store (stdlib): trades, trade_events, trade_market_snapshots,
                     trade_parameters, trade_outcomes, counterfactual_exit_results,
                     ai_predictions, model_versions, parameter_recommendations,
                     journal_data_quality (+ CSV export)
  data_quality.py    missing / stale snapshots, non-monotonic timestamps, duplicate fills,
                     contract mapping
  exit_replay.py     counterfactual exit replay of SL / TSL policies on IDENTICAL premium
                     paths (+ optional profit-lock + runner policy, default off)
  exit_probability.py P(milestone before stop | X), E[net P&L | X, rule], calibration
  recommendation.py  chronological holdout + walk-forward validation, recommendation ->
                     validation -> paper test -> approval state machine (never applies)
  report.py          per-trade learning report (actual vs hypothetical kept apart)

Everything here is pure except database.py (sqlite3 only). Redis wiring lives in
run_journal_engine.py. Nothing in this package changes live trading parameters: Risk
Management and the Circuit Breaker keep authority (spec §1, §11).
"""
