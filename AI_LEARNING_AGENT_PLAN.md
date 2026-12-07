# Option Rider — Self-Learning AI Agent: Design & Build Plan

Written 2026-12-07. Source: *Option Rider Algo For Algobuilders-3.docx* (Module 5 "AI Historical
Intelligence Engine", Step 6 "Adaptive Learning", ICARE "Learning Module", §27 "Executor feeds
back into Trade Ranking", Module 20 "AI-Driven Trade Journal Engine"), checked against the code
in `angel_md_redis/` and `scenario_lab/`.

---

## 0. In one paragraph

The spec does **not** ask for a robot that trades and rewrites itself. It asks for a disciplined
learning loop:

```
record -> label -> learn -> replay -> validate on unseen data -> recommend -> paper test -> approve -> deploy
```

The AI **recommends**; deterministic Risk Management (ICARE) and the Circuit Breaker keep full
authority. In the spec's words: *"not an AI that changes its settings after every winning or
losing trade"*, *"the AI must never override a hard risk limit"*, *"for the first version, use
interpretable statistical models"*.

**Explained simply:** the bot is a student with a diary. After every trade it writes down what it
saw, what it did and what happened. Every week it studies the diary to find patterns ("in a
strong trend, a wider trailing stop made more money"). It does not change its own rules. It
shows you the evidence, tries the idea on paper first, and you approve before anything changes.
Risk limits sit behind a locked door it has no key to.

---

## 1. Inputs — what the AI looks at

### A. Features at decision time

Use only information known at that moment. Never use a later bar, later OI or a completed candle.

| Group | Features | Produced by (live) |
|---|---|---|
| Underlying trend | EMA 9/26 state, Supertrend bias, HTF trend, pivots / breakout state, momentum | run_ema_cross, run_supertrend_bias, run_htf_trend_filter, run_daily_pivots, run_momentum_confirm |
| Volume / flow | buy/sell imbalance, volume surge, order flow, smart money | run_volume_analyzer, run_order_flow, run_smart_money |
| Expected move | EM points / %, direction, confidence, GPS-adjusted confidence | run_expected_move |
| Option contract | strike offset (ATM±n), delta, gamma, theta, vega, IV, IV change, premium, days to expiry | run_greeks, run_strike_intel |
| Liquidity | liquidity score / band, spread %, depth, OI, OI change, OI build-up | run_liquidity_score, run_bidask_analyzer, run_oi_analysis |
| Greeks regime | regime (markup / distribution …), GPS, breakout readiness, exit readiness | run_greeks_regime |
| Market-wide | advance/decline breadth, sector strength, volatility regime, India VIX, time of day | run_portfolio_intel, run_market_regime |
| Scores | SIE strike score, probability, calibrated probability, trade quality, risk class, EV | run_strike_intel, run_probability, run_icare |
| Parameters used | fixed SL %, TSL rule (activate %, trail %), hold minutes, model / strategy version | run_icare, run_adaptive_tsl |

### B. Outcome labels (the "answers")

- Premium path from entry to exit (second-level where available), highest and lowest premium with timestamps.
- Target reached **before** the stop: +20 / +40 / +60 / +100 % premium.
- Net P&L after brokerage, taxes and slippage; MFE / MAE; holding time.
- What happened after the actual exit (missed upside).

### C. Execution feedback

- Expected vs actual slippage, partial fills, rejected or cancelled orders, by symbol × time of day × spread × size.

---

## 2. Outputs — what the AI produces

| # | Output | Example |
|---|---|---|
| 1 | Calibrated probability: P(target before stop \| X) | "62 % (±6 %), 410 similar setups" |
| 2 | Expected net P&L: E[net P&L \| X, exit rule] after costs | "+₹380 per lot with trail 12 %" |
| 3 | Best strike for this setup (strike expectancy) | "40-pt expected move → ATM+1 has the best expectancy" |
| 4 | Best exit policy, chosen from approved bounds only | "trail 12 % beats trail 8 % for momentum setups" |
| 5 | Size suggestion, a **cut-only** multiplier | "EXPIRY_DAY → 0.5×" |
| 6 | Slippage penalty for ranking | "SBIN 09:20 expected 0.2 %, actual 0.8 % → penalise" |
| 7 | Recommendation report | sample size, uncertainty, drawdown impact, *evidence: sufficient / insufficient*, *action: paper test / approve / reject* |

Every output carries `model_version` and reason codes, and is logged with its inputs.

---

## 3. Decisions it may and may not take

| Allowed: recommend → shadow → human approval | Never allowed |
|---|---|
| Rank or skip a candidate | Raise per-trade, daily or portfolio risk limits |
| Choose the strike | Bypass the Circuit Breaker / kill switch |
| Choose an exit rule within approved bounds | Remove the fixed stop-loss (Layer 1) |
| Shrink position size | Increase size because its own confidence rose |
| Add a slippage penalty | Place orders itself |

---

## 4. Which AI models

The spec requires **three separate models**, not one opaque score:
1. an outcome probability model,
2. an exit-policy evaluation model,
3. a parameter recommendation model.

| Stage | Model | Why |
|---|---|---|
| **Now** (little data) | Bucket statistics with empirical-Bayes shrinkage, Wilson confidence intervals, k-nearest "similar past setups" (analogues) | Works on small samples, fully explainable. **Already built.** |
| **Next** (≥ ~1,000 labelled setups) | Logistic regression (baseline) → **LightGBM** gradient-boosted trees for P(target before stop) and E[net P&L]; isotonic calibration; SHAP explanations | Best fit for tabular data; fast on CPU; handles mixed / missing features; SHAP shows *why*. Must beat the baseline in walk-forward tests, after costs. |
| **Exit learning** | Counterfactual replay of every recorded premium path under each exit rule, then selection by walk-forward | Exactly what Module 20 asks for; engine already exists. |
| **Later** (optional) | Contextual bandit (Thompson sampling) choosing among *approved* exit rules, paper only | The "learns by itself" part, but bounded. |
| **Avoid** | Deep learning, reinforcement learning on live money, an LLM placing trades | Too little data, non-stationary markets, not explainable or testable. |
| **LLM (Claude), off the trade path** | Daily review agent: reads journal + recommendation reports and writes a plain-English summary (what worked, what failed, what to test next) | Helpful for the human, but too slow and non-deterministic for the order path. |

### One general engine, not one model per stock

- **One pooled model** is trained on the setups of all stocks together. It learns market
  patterns that hold across names (trend + volume + OI + Greeks + liquidity → outcome).
- **The stock's character enters as features**, not as a separate model:
  - sector;
  - liquidity tier;
  - typical volatility / ATR %;
  - average spread;
  - lot value;
  - index vs stock.
- **Stock-specific adjustment only with enough evidence.** A per-stock win rate is shrunk toward
  the general one (empirical Bayes, as `strike_learning.py` and the journal's
  ALL → SYM → SYM_PHASE buckets already do). A stock with few trades stays close to the general
  model, and its own history counts more as its sample grows.
- **Why not per-stock models:** each stock has only a few hundred setups in two years, even fewer
  once split by phase or exit rule. Per-stock models would memorise noise. A general model can
  also score stocks with no training history (e.g. RELIANCE / TCS / SBIN, which lack Fyers
  option data).
- **Validation checks both:** overall walk-forward results, and per-sector / per-liquidity-tier
  results, so a model that works on average but fails on one group is caught.

Validation rules for every model:
- chronological walk-forward only (no random shuffling);
- no look-ahead or leakage;
- costs and slippage included;
- calibration checked per volatility regime;
- a drift monitor cuts confidence or disables the model when live results depart from validated behaviour.

---

## 5. What already exists (2026-12-07)

| Piece | Where | Status |
|---|---|---|
| Event-driven trade database (trades, trade_events, snapshots, parameters, outcomes, counterfactual_exit_results, ai_predictions, model_versions, parameter_recommendations, journal_data_quality) | `app/journal_engine/database.py`, `run_journal_engine.py` | Built, **0 trades recorded** |
| Counterfactual exit replay (fixed SL + TSL policies) | `app/journal_engine/exit_replay.py` | Built |
| Exit-outcome probabilities with Wilson intervals | `app/journal_engine/exit_probability.py` | Built |
| Recommendation validation (holdout, walk-forward, drawdown check) | `app/journal_engine/recommendation.py` | Built |
| Bucket learning (shrunk win rate / expectancy → hist_score) | `app/strike_learning.py`, `run_strike_learning.py` | Built |
| Analogues, walk-forward, drift signal | `app/portfolio_intel/historical.py` | Built |
| Slippage calibration | `app/slippage_calibration.py` | Built |
| Calibrated probability (shadow, record only) | `run_probability.py` `calibrated_probability` | Built 2026-12-07 |
| Learning reports | `learn_weights.py` | Built |
| **Historical labelled dataset (backtest replay)** | `scenario_lab/` | **Missing:** lab has only underlying 1-minute candles; no option data, no replay |
| **ML training pipeline** (scikit-learn, lightgbm) | — | **Missing:** libraries not installed |
| **Model registry in use** | `model_versions` table | Table exists, unused |
| **AI score feeding SIE / Probability / Ranking (shadow)** | — | **Missing** |
| **Approval screen** | Streamlit | **Missing** |
| **LLM daily review agent** | — | **Missing** |

**Biggest gap: data.** The live journal is empty, so nothing has learned yet. Waiting for live
paper trades would take months. Two years of Fyers 1-minute history can provide thousands of
labelled examples now.

---

## 6. Build plan

| Phase | Work | Exit criterion |
|---|---|---|
| **0. Collect** (ongoing) | Run the pipeline daily in paper mode; journal fills with real trades and premium paths; watch `journal_data_quality` | ≥ 50 closed paper trades with full paths |
| **1. Historical dataset** (1–2 wk) | Fyers data → scenario_lab → replay the live rules over history → labelled setups (see §7) | Thousands of setups; leakage tests pass |
| **2. Labels** (1 wk) | Outcome labeller: target-before-stop at +20/40/60/100 %, net P&L after charges + modelled slippage, MFE/MAE; every exit rule via `exit_replay` | One table: setup → outcome per exit rule |
| **3. Baselines** (1 wk) | Bucket model + logistic regression; calibration plots; monthly walk-forward | Report: do the scores mean anything? |
| **4. LightGBM** (1–2 wk) | Install lightgbm + scikit-learn; train P(target before stop) and E[net P&L]; isotonic calibration; SHAP; register in `model_versions` | Beats baseline out-of-sample after costs |
| **5. Shadow integration** (1 wk) | `run_ai_scorer.py` → `md:ai:score`; SIE / Probability / Ranking / ICARE record it but do not act; strike-expectancy and exit-policy recommendations into the journal | ≥ 2 weeks of shadow logs: AI pick vs actual pick |
| **6. Drift + approval** (1 wk) | Live-vs-validated drift monitor (auto-reduce / disable); approval page in the Streamlit dashboard | No recommendation goes live without approval |
| **7. Controlled go-live** | One switch at a time: strike choice → exit rule → size cuts; each starts paper, then approved | Monthly retrain; walk-forward result holds |
| **8. Optional** | Bandit over approved exit rules (paper); Claude daily review agent | Behind its own mode flag |

---

## 7. Phase 1 in detail — Historical dataset

**Goal:** turn two years of past market data into thousands of "what the algo would have seen →
what happened next" examples, so the AI has something to learn from before live trades exist.

### Data source

Fyers parquet on Google Drive (folder `fyers`, shared read-only), 2024-12 → 2026-11:
- `eq_1m`: all 216 symbols;
- `opt_1m`: IV + Greeks + OI;
- `fut_1m`.

**Known gaps (Phase 0, 2026-12-06):**
- Options and futures cover only ~95–97 symbols. RELIANCE, TCS, SBIN, ITC, BAJFINANCE, NIFTY and BANKNIFTY are missing.
- Option bars are forward-filled (≈ 55 % have volume = 0).
- `ts` is the bar START.
- Each expiry file covers only the near-month window.
- Some files are stubs.

### Steps

| # | Step | Output |
|---|---|---|
| 1.1 | **Download** with rclone, per expiry / symbol, after 15:30 IST (≈ 11 GB; ~8 GB RAM free while live runs) | `scenario_lab/data/raw/fyers/...` |
| 1.2 | **Curate** to the lab layout: `ts_ms` = bar END (live convention), IST session 09:15–15:30, `traded` flag (volume > 0) vs forward-filled, drop stubs, one parquet per symbol per month | `data/candles/...`, `data/options/tf=1m/symbol=X/expiry=Y/...` |
| 1.3 | **Quality report**: coverage per symbol / day, % filled bars, missing strikes around ATM, IV / Greeks sanity | `reports/data_quality_*.md` |
| 1.4 | **Replay the live rules** bar by bar using the live code in `angel_md_redis/app` (read-only, as `lab/live_code.py` already does): indicators → entry trigger → expected move → strike ranking (SIE) → probability → ICARE sizing | candidate list with every feature **as of the decision bar** |
| 1.5 | **Simulate the fill**: enter at the next bar's price + modelled spread / slippage; skip bars that are forward-filled (no real trade) | entry price, realistic |
| 1.6 | **Record the premium path** from entry to EOD (and post-exit window) for later labelling (Phase 2) and exit replay | `data/setups/setups_*.parquet` + `paths_*.parquet` |
| 1.7 | **Leakage tests**: no feature timestamp ≥ decision time; indicators recomputed on truncated history equal the replayed value; filled bars never used as fills | `tests/test_no_lookahead.py` |

### Rules

- Offline only: no Redis, no orders; safe while the live pipeline runs.
- Same code as live (import, don't copy) so backtest and live compute identically.
- Process per symbol / expiry with memory caps; heavy runs after 15:30 IST.
- Results are *illustrative* until validated in later phases; Phase 1 only produces data.

### Done when

- the quality report is reviewed;
- the setup table holds thousands of rows across ~95 symbols and ≥ 18 months;
- leakage tests pass;
- the user signs off on the coverage gaps (missing large caps, index options).

---

## 7b. Build status (2026-12-07)

| Phase | Status | Code (scenario_lab/) |
|---|---|---|
| 1 Historical dataset | **Built + tested** | `phase1.py`, `curate_fyers.py`, `replay_fyers.py`, `lab/fyers.py`, `lab/replay.py` |
| 2 Labels + exit rules | **Built + tested** | `phase2_labels.py`, `lab/labels.py` (reuses the live `journal_engine` replay) |
| 3 Baselines | **Built + tested** | `phase3_baselines.py`, `lab/models.py` |
| 4 LightGBM + verdict | **Built + tested** | `phase4_model.py`, `lab/models.py`, `lab/features.py` |
| 4b Portfolio backtest | **Built + tested** | `phase4b_backtest.py`, `lab/backtest.py` |
| 2b Exit learning (Module 20 on Fyers) | **Built + tested** (2026-12-07; runs after 4b) | `phase2b_exit_learning.py`, `lab/exit_learning.py`, `lab/market_context.py`, `lab/evidence.py`; plan `JOURNAL_FYERS_TEST_PLAN.md` |
| 5 Shadow scoring | Scorer contract built (`lab/ai_score.py`); live worker **not yet** | after the client's model returns |
| 6 Drift + approval | `drift_status()` built; dashboard approval **not yet** | live pipeline |
| 7-8 | Not started | — |

- One command runs phases 1-4b and 2b: `run_all.py`.
- The client guide is `BACKTEST_AND_AI_GUIDE.md`.
- The client package is `scenario_lab/dist/option_rider_phase1.zip`.

**Full-data readiness fixes (2026-12-07):**
- Phase 1 loads one option expiry at a time (`LazyBook`) and streams the price paths to disk, so memory per
  worker stays flat. The output is identical to before.
- Phase 2 labels stocks in parallel (`--workers`) and can resume. Exit results are saved in a slim form and the
  rules are compared one at a time. The output is identical to before.
- Slim install: `requirements-client.txt` (numpy, pandas, pyarrow, scikit-learn, lightgbm, tzdata). The lab
  defines `IST` itself, so it no longer imports `app.history_bootstrap`, which needs redis.
- All text files are written as UTF-8, and `run_all.py` sets UTF-8 for its child processes (Windows).
- Tested from the bundle with a clean install: Python 3.11 and 3.14, pandas 2.3 and 3.1, identical reports.
  29 tests pass. Not yet run on a real Windows machine.
- Phase 2 also replays the live adaptive trailing stop (Module 18) as two extra rules: `ADAPTIVE_TSL` (as live)
  and `ADAPTIVE_TSL_V2` (regime, IV level, structure stop). Phase 1 saves the stock's minute context for it
  (`context.parquet`). Lab tests: 36.

**Sample results (3 stocks, Aug-Nov 2026; illustrative only, far too little data):**
- 822 signals and 4,028 entries.
- Every exit rule lost about 3-4 % per trade after costs when ALL signals are taken.
- The Phase 4 verdict was REJECTED, which is correct behaviour on this little data.

## 8. Guard rails (apply to every phase)

1. Hard limits, fixed SL and the Circuit Breaker always win; the AI can only cut size.
2. Every model change goes: backtest → walk-forward → paper/shadow → human approval → gradual enable.
3. One trade never changes a parameter; recommendations show sample size and uncertainty.
4. Every prediction is logged with inputs, model version and reasons, so it can be reproduced.
5. Drift detected → confidence reduced or model disabled automatically.
6. Confirm with the user before anything that could place real orders (EXEC_MODE paper/live).
