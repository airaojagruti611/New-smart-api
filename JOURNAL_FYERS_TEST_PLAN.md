# Module 20 (Trade Journal / exit learning) on Fyers history — test & storage plan

Written 2026-12-07. Builds on `AI_LEARNING_AGENT_PLAN.md` (Phases 1–4b, built) and the live journal
engine (`angel_md_redis/app/journal_engine/`). Offline only: no Redis, no orders, no live parameter change.

## Status (2026-12-07): G1–G8 BUILT and run on the 3-stock sample

| Gap | Built as |
|---|---|
| G1 | `phase2_labels.py` report section "vs what runs LIVE today"; `phase2b_exit_learning.py --baseline ADAPTIVE_TSL` (default). The AI model's learning label stays `SL15_T10` (Phases 3–4 unchanged) |
| G2 | `lab/labels.py` `EXTRA_POLICIES` = `PROFIT_LOCK` (live `exit_replay.profit_lock_policy`: SL15, trail 10 until +40 %, then lock leg 8 % / runner 12 % while >= 3 of 4 Supertrend votes back the trade, causal from context.parquet). 2-lot unit, buy charged as two 1-lot orders, ₹ per lot. `--no-profit-lock` to skip |
| G3 | `phase2_labels.py` saves the live `label_trade()` labels per rule (`parts/symbol=X/prob.parquet`); `lab/exit_learning.estimate_frame` = live `estimate()` vectorised (tested equal) |
| G4 | `lab/market_context.py`: breadth / sector breadth / equal-weight index from every stock's 1-minute closes, stock vol regime (20-session RV percentile, previous sessions only), + side, setup level, signal strength, strike, DTE, time of day, Supertrend trend, IV / OI change / volume surge terciles cut on the development period. Cached in `data/context/` |
| G5 | entry scopes ALL / LIVE_GATES (HTF + volume gates) / AI_TOP (Phase 4 picks via `lab.backtest.candidates`) |
| G6 | `calibration_rows`: earlier 70 % of development -> later 30 %, live `calibration()` (Brier, ECE), unconditional vs per field |
| G7 | `lab/evidence.py` -> `data/journal/backtest_evidence.sqlite3` (+ copy in `reports/`); live side `app/journal_engine/backtest_evidence.py` + `run_journal_engine.py --backtest [--all]` (read-only, labelled BACKTEST_EVIDENCE) |
| G8 | default final period = last 1–3 months (`--final-from` to set); only development-VALIDATED candidates are checked on it; `data/runs/final_lock.json` flags re-looks with other settings |

Steps 4–6 below became ONE script, `phase2b_exit_learning.py`, run by `run_all.py` after Phase 4b
(AI_TOP needs Phase 4). Reports are flat in `reports/` (`phase2b_exit_learning.md`, `phase2b_verdicts.csv`,
`phase2b_exit_probability.csv`, `phase2b_calibration.csv`); each run's report + manifest is also kept in
`data/runs/<run_id>/`. Tests: `scenario_lab/tests/test_exit_learning.py` (13),
`angel_md_redis/tests/test_journal_backtest_evidence.py` (3). Two runs with the same inputs give identical
reports (checked).

Sample result (HDFCBANK, ICICIBANK, INFY; 2026-08-26..11-23; development before 2026-11-01, final = Nov):
567 comparisons vs ADAPTIVE_TSL; 3 VALIDATED after the final check, all `SL15_TGT40` (ALL / oi_change=MID
+2.25 %/trade, ALL / sector_breadth=WITH +1.95 %, LIVE_GATES / volume_surge=LOW +1.17 % on 49 trades).
~14 could pass development by luck; many development passes failed the final period. Far too little data
to act on: the full client run decides. Runtime 9 s (≈ 30–60 min estimated at full scale).

## 1. The question we are answering

> For a given setup type and market condition, which exit rule earns the most **after costs** on trades
> it has **not seen**, without cutting short the rare +100 % premium winners, and with drawdown inside
> the limit? Compared against **what runs live today** (the Module 18 adaptive trailing stop).

The answer must come out in the brief's own words, e.g.
*"For setup X in HIGH volatility, SL15_T12_A10 beat ADAPTIVE_TSL by +0.6 % per trade on 1,200 unseen
trades (95 % CI +0.2..+1.0), drawdown within limit. Evidence: sufficient. Action: paper test."*

## 2. What already exists (no rework)

| Piece | Where | Status |
|---|---|---|
| Download + curate Fyers (bar-END `ts_ms`, `traded` flag, stubs dropped) | `scenario_lab/download_fyers.py`, `curate_fyers.py` | built, tested |
| Replay live entry rules → setups with features **as of the decision minute** | `phase1.py`, `lab/replay.py` | built, leakage-tested |
| Premium path per entry (1-min option bars to 15:30, IV, delta, gamma) | `data/setups/symbol=X/paths.parquet` | built |
| Exit replay of N rules on the SAME path, using the live `journal_engine.exit_replay` | `phase2_labels.py`, `lab/labels.py` | built (9 rules incl. `ADAPTIVE_TSL`) |
| Chronological holdout + walk-forward verdict using live `recommendation.validate_candidate` | `phase2_labels.py` | built |
| Milestone labels (+20/40/60/100 %), MFE, big winners cut short | `lab/labels.py` | built |

Sample run (3 stocks, Aug–Nov 2026): 4,028 entries; every rule loses 3–4 % per trade when ALL signals are
taken, so exit rules alone cannot rescue the entry set. Only the **relative** comparison is meaningful.

## 3. What is missing for Module 20 (the work)

| # | Gap | Change |
|---|---|---|
| G1 | Baseline is a fixed rule (`SL15_T10`), not what runs live | Phase 2 `--base ADAPTIVE_TSL`; every report row is "vs live" |
| G2 | Profit-lock + runner policy (brief §5) is not in the replay set | Add `PROFIT_LOCK` (lock at +40 %, lock leg trail 8 %, runner trail 12 % while trend strong) replayed on a **2-lot** unit (a 1-lot trade cannot split; reported as such) |
| G3 | §4 probability tables are not produced on history | New `phase2b_exit_probability.py`: runs the live `journal_engine.exit_probability` (`label_trade` / `estimate`) per policy: P(fixed stop), P(+20/40/60/100 %), P(target **before** stop), P(reversal from MFE), P(profit preserved), E[net P&L], 10th-pct downside / CVaR, **share of net P&L from exceptional (+100 %) paths**. Wilson 95 % intervals, n ≥ 30 guard |
| G4 | Conditioning only on what Phase 1 saved | Add context **as of the decision minute** to `context.parquet`: market breadth (A/D % across all 216 `eq_1m` stocks), sector breadth, equal-weight 216-stock index direction (proxy: Fyers has no NIFTY/BANKNIFTY), realised-vol percentile (own history) → vol regime, DTE bucket, trend strength (ST alignment count), IV level / 15-min IV change, OI change, volume surge. Leakage test for each new field |
| G5 | Exit verdict measured on ALL signals only | Report per **entry scope**: `ALL`, `LIVE_GATES` (what the live gates would take), `AI_TOP` (Phase 4 model's picks, when accepted). Exit and entry interact |
| G6 | No calibration check of the probabilities | Estimate on train months, score on test months: Brier, reliability bins, per policy and bucket |
| G7 | No single evidence store the live journal can read | §5 storage below + `export_evidence.py` |
| G8 | Untouched final test period not formalised | Lock the last 3 months (2026-09 → 2026-11) as **final OOS**: never used to choose rules, only to confirm the winner once |

## 4. How the test runs (steps)

| Step | Command (scenario_lab) | Output | Who / where |
|---|---|---|---|
| 1 | `python download_fyers.py` then `curate_fyers.py` (as today) | `data/raw`, `data/candles`, `data/options` | client laptop, after 15:30 |
| 2 | `python phase1.py --workers N` (+ G4 context fields) | `data/setups/symbol=X/{setups,paths,context}.parquet` | client |
| 3 | `python phase2_labels.py` (PROFIT_LOCK + odds labels included; report compares with ADAPTIVE_TSL) | `data/labels/...` (`parts/symbol=X/{labels,results,prob}.parquet`) | client |
| 4–6 | `python phase2b_exit_learning.py [--final-from YYYY-MM-DD]` (run_all.py runs it last): context, odds, calibration, verdicts per scope × bucket vs `ADAPTIVE_TSL`, **one** confirmation on the locked final period, evidence export | `data/labels/exit_prob.parquet`, `reports/phase2b_*.md/.csv`, `data/journal/backtest_evidence.sqlite3` (+ `reports/` copy), `data/runs/<run_id>/` | client → sends back `reports/` + `data/runs/` |
| 7 | Copy `backtest_evidence.sqlite3` to `angel_md_redis/data_lake/journal/`; `python run_journal_engine.py --backtest [--all]` lists it as `BACKTEST_EVIDENCE` (read-only, never applied). You choose paper-test / reject | CLI (dashboard panel: not built) | here |
| 8 | Once ≥ 100 live paper trades exist: compare live outcomes with the backtest's predicted P / E[net] per bucket (drift). Approve only if live agrees | `run_journal_engine.py --learn` | here |

Order of comparison inside steps 3–5: same trades, same path, same costs; the rule set is fixed **before**
looking at the final period; no rule is tuned per stock.

## 5. How the data is stored

Principle: **Parquet is the store of record for anything large** (paths, labels, per-trade × policy
results). **SQLite holds the small, queryable evidence** in the SAME schema the live journal uses, in a
**separate file** so backtest rows can never be mistaken for live trades.

```
scenario_lab/
  data/
    raw/fyers/...                                   as downloaded, read-only
    candles/tf=1m/symbol=X/month=YYYY-MM.parquet     curated underlying (bar END ts_ms, IST session)
    options/tf=1m/symbol=X/expiry=YYYY-MM-DD/...     curated options (+ traded flag)
    setups/symbol=X/
      setups.parquet        one row per setup x strike offset; features AS OF decision minute
      paths.parquet         premium path: setup_id, strike_offset, ts_ms, o/h/l/c, v, traded, iv, delta, gamma
      context.parquet       minute context (breadth, sector, regime, ...) for replay + conditioning   [G4]
    labels/
      parts/symbol=X/       resumable per-stock outputs
      labels.parquet        one row per entry: features + outcome labels (MFE/MAE + timestamps, milestones)
      parts/symbol=X/results.parquet  one row per entry x policy (net %, net Rs, MFE, capture, censored) [slim]
      parts/symbol=X/prob.parquet     one row per entry x policy: live label_trade() labels (stop, +m held,
                                       +m before stop, reversal, preserved, exceptional, exit ts)
      exit_prob.parquet     per policy x scope x bucket: n, P(...) with Wilson CI, E[net], CVaR, exceptional share
    context/
      market_minutes.parquet   per minute: stocks, breadth %, equal-weight return %, sector breadth
      vol_regimes.parquet      per stock x date: RV20 (previous sessions), percentile, LOW/NORMAL/HIGH
    journal/
      backtest_evidence.sqlite3                      live JournalDB schema, source = FYERS_BACKTEST   [G7]
    runs/<run_id>/manifest.json                      reproducibility (below)
  reports/
    fyers_quality.md, phase2_exit_policies.md, phase2b_exit_learning.md, phase2b_verdicts.csv,
    phase2b_exit_probability.csv, phase2b_calibration.csv, backtest_evidence.sqlite3 (copy)
  data/runs/<run_id>/manifest.json + phase2b_exit_learning.md, data/runs/final_lock.json
```

### SQLite evidence file — which live tables, what goes in

| Table (live schema) | Backtest content | Rows (full data, est.) |
|---|---|---|
| `model_versions` | one row per run: kind `EXIT_REPLAY_BACKTEST`, policies, costs, date range, symbols, code git hash, dataset manifest path | 1 per run |
| `parameter_recommendations` | one row per (scope, bucket, candidate policy) vs `ADAPTIVE_TSL`: n, holdout mean diff, 95 % CI, t, walk-forward wins, drawdown impact, final-period confirmation, status; `applied` = 0 (enforced) | hundreds |
| `counterfactual_exit_results` | **aggregates** per policy × bucket (not per trade) | thousands |
| `journal_data_quality` | Fyers gaps: missing symbols, stub files, % forward-filled bars, blank Greeks, per symbol / month | thousands |
| `trades`, `trade_events`, `trade_market_snapshots` | **not filled** from backtest (would be ~10⁶–10⁸ rows; the parquet path is the record). A recommendation row stores `evidence_ref` = run_id + parquet paths | 0 |

Per-trade × policy rows stay in Parquet: at full scale (~95 symbols × 24 months) the sample scales
~250×: roughly **3–4 GB** of setups/paths and **~1 GB** of labels/exit results — fine for Parquet,
too heavy for SQLite and for the live machine (≈ 8 GB RAM free while live runs). Hence the client
laptop runs steps 1–6 and returns only `reports/<run_id>/` + `backtest_evidence.sqlite3` (a few MB).

### Run manifest (every run)

`data/runs/<run_id>/manifest.json`: run_id (UTC timestamp), code hash (sha1 of the lab scripts and the
live journal / adaptive-TSL modules: the folder is not a git repo), settings hash, Python / pandas versions, symbols and months included, policies with exact rules,
cost model (charges.json version, half-spread %), train / holdout / final-period boundaries, row counts per
layer, data-quality summary. Two runs with the same manifest must give identical reports (tested).

### Live vs backtest separation

- Live journal: `angel_md_redis/data_lake/journal/trade_journal.sqlite3` (real paper / live trades only).
- Backtest evidence: `scenario_lab/data/journal/backtest_evidence.sqlite3`, copied next to the live DB as
  `backtest_evidence.sqlite3` and opened **read-only** by the journal engine / dashboard.
- Learning tables of the live engine never ingest backtest rows; backtest only supplies *prior evidence*
  shown beside live evidence.

## 6. Known limits (stated in every report)

- 1-minute bars: the order of high and low inside a bar is unknown → exits fill on the bar LOW then CLOSE,
  the trail never follows a bar HIGH (conservative). Real live trails see ~1-s bids.
- No bid/ask depth in Fyers → spread is modelled (0.5 % half-spread) and slippage calibration cannot be
  learned from history.
- Options cover only ~95 of 216 stocks; RELIANCE, TCS, SBIN, ITC, BAJFINANCE and the index options are
  missing. Results do not transfer to them automatically.
- ~47–55 % of option bars are forward-filled (no trade) → dropped; Greeks blank on ~10 % of rows.
- The entry set loses money on its own; exit-rule results are relative.
- A rule that wins on history becomes **paper test**, never live, until live paper trades agree (step 8).

## 7. Done when

- [done 2026-12-07] G1–G8 built with tests (leakage tests for every new context field; replay of `PROFIT_LOCK` on a known
  path; probability tables match hand-computed counts; SQLite `applied` constraint holds).
- [pending] A full client run returns `exit_verdict.md` with a brief-style sentence per scope × bucket, plus the
  evidence SQLite, and the final-period confirmation is reported once.
- [pending] You have reviewed which (if any) rule goes to paper testing.
- Not built (optional): dashboard panel for the backtest evidence; IV change over 15 min as a condition
  (Phase 1 does not save it yet).

## 8. Effort (rough)

| Work | Size |
|---|---|
| G1 baseline switch, G8 final-period lock, G5 entry scopes | small (existing scripts, flags + report sections) |
| G2 profit-lock policy in Phase 2 (2-lot unit) | small–medium |
| G3 + G6 `phase2b_exit_probability.py` (reuses live `exit_probability`) | medium |
| G4 context fields (breadth / sector / regime across 216 stocks) + leakage tests | medium–large (largest piece) |
| G7 `export_evidence.py` + read-only loader in the journal engine | medium |
| Client bundle rebuild + guide update | small |
