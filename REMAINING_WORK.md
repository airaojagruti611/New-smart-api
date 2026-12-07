# Option Rider — Remaining Work

> Gap analysis of `Option Rider Algo For Algobuilders-3.docx` against the code in `angel_md_redis/`.
> Status as of 2026-12-04. All spec modules and every gap from the 2026-11-13 audit of the `-3.docx`
> (incl. each developer acceptance checklist) now have code. What is left needs a live account or
> market hours, or is a switch from shadow to enforce mode (see the bottom sections).
> Last full test run: 686 passed (2026-11-13); not re-run since 2026-12-04 (pytest not installed on this machine).
> Size: S = hours, M = 1–3 days, L = a week or more.

---

## ✅ Done

| # | Module | Code |
|---|---|---|
| 1 | Indicator Signals (Supertrend, EMA Cross, Pivots, multi-timeframe filter) | `supertrend.py`, `ema_cross.py`, `pivots.py`, `htf_trend_filter.py`, `indicator_score.py` |
| 2 | Volume Analyzer | `volume_analyzer.py` |
| 3 | Market Regime Detector | `market_regime_detector.py` |
| 4 | Bid-Ask Analyzer (all 7 sub-parts) | `bidask_analyzer.py`, `smart_money.py`, `order_flow.py`, `stock_entry_exit.py`, `option_liquidity_exit.py`, `bidask_imbalance.py`, `composite_score.py` |
| 5 | Open Interest Calculations | `oi_analysis.py` |
| 6 | Greeks Calculator | `greeks_poller.py`, `option_pricing.py` |
| 7 | Liquidity Score | `liquidity_score.py` |
| 8 | Expected Move Calculator + Step 6 adaptive learning (record mode) | `expected_move.py`; `trade_outcome.py` / `run_paper_tracker.py` (actual vs expected spot move) → `strike_learning.py` |
| 9 | Greeks Change Predictor | `greeks_change.py`, `greeks_phase.py` |
| 10 | Strike Price Selector / Strike Intelligence Engine | `strike_select.py`, `strike_intel.py` |
| 11 + 20 | Lot Sizing + Capital Allocation (ICARE) | `icare.py`, `capital_alloc.py`, `broker_funds.py` (reads `md:account:latest`) |
| 12 | Probability Engine | `probability_engine.py` |
| 13 | Trade Ranking Engine | `app/trade_ranking/` |
| 14 | Order Executor / Trade Entry | `app/order_executor/` |
| 15 | Exit Order Module | `app/order_executor/exit_engine.py`, `run_trade_journal.py` |
| 16 | Circuit Breaker / Kill Switch | `circuit_breaker.py`, `run_circuit_breaker.py` |
| 17 | Risk Management (incl. volatility-scaled risk) | `icare.py` (`ICARE_VOL_RISK_*`) |
| 18 | Adaptive Trailing SL & Re-entry | `adaptive_tsl.py` |
| 19 | Slippage Estimator | `slippage_estimator.py`, `run_slippage_estimator.py` |
| 21 | Portfolio Exposure Monitor | `portfolio_exposure.py`, `run_portfolio_exposure.py` |
| 22 | Trade Journal Engine | `trade_journal.py`, `run_trade_journal.py` |
| — | Broker Bridge (Angel SmartAPI) | `app/order_executor/broker.py` (disabled until static IP) |
| — | Add-ons 1–11 | `addons.py`, `run_addons.py` |

Module 23 (Accumulation Phase Detector) was dropped from the `-3.docx` spec.

---

## ❌ Spec gaps (from the -3.docx audit, 2026-11-13)

### A. Exit Order Module (doc ~4380–4716) — highest priority, it protects money
Done in `app/exit_decision.py` (pure, `tests/test_exit_decision.py`) + worker `run_exit_engine.py`
(`EXIT_ENGINE_MODE=shadow` default; `active` = the journal closes on its decision).
- [x] Exit cond. 2: Fibonacci 0.236 retracement exit `H − (H − E) × 0.236` — `fibonacci()`, bid-based, `EXIT_FIB_LEVEL`, armed at `EXIT_FIB_MIN_GAIN_PCT` (5 %), `EXIT_FIB_CONFIRM_TICKS` (2) against bad ticks
- [x] Exit cond. 3: spread-deterioration exit — `spread()` on the held contract (limit + widening vs entry, persistence, bid qty vs position, `md:optexit` EXIT_NOW / bids vanished → `execution_policy=EMERGENCY`); closes via the journal in active mode
- [x] Exit cond. 4: selling pressure + adverse OI at the held strike — `flow_oi()`; strike OI (`md:oi:latest:{TSYM}`) and underlying build-up (`md:oi:futures:latest:{SYM}` when published, else the option-chain vote, labelled) kept as separate evidence
- [x] Exit cond. 5: trend-exhaustion exit (multi-signal, `EXIT_EXHAUSTION_SIGNALS`, default 3) — `exhaustion()`
- [x] Exit cond. 6: Greeks exit incl. theta burden `|θ/day| × days / premium` — `greeks()`; DISABLED on stale Greeks, theta alone only warns, exit needs flow / trend corroboration
- [x] Exit aggregator + priority (SL > TSL > Fib > spread > flow > Greeks > exhaustion); one `EXIT_POSITION` on `md:exit:command` with `primary_reason`, `triggered_reasons`, TSL / Fib prices, urgency — `aggregate()` / `build_command()`, dedup per trade
- [x] Exit policy config (Fib level, spread limit, confirmation count, intraday/overnight) — `ExitPolicy.from_env()` (`EXIT_*`)
- [x] Exit record: secondary triggers + market / Greeks snapshot at exit — `exit_*` fields on `md:journal` records; reasons also on `md:exec:exit_request` and the executor's exit report
- [x] **Decided:** a TSL hit exits immediately (spec cond. 1). Module 18 confirmation is opt-in: `TSL_CONFIRM_EXIT=1`
- [x] Module 18 V2 (2026-12-07), `TSL_V2_MODE=shadow` by default: market regime (NEWS_DRIVEN / VOLATILE /
  SIDEWAYS / STRONG_TRENDING / TRENDING; no news feed, so NEWS_DRIVEN = VIX jump or shock bar), IV level in the
  volatility score, market-structure stop (swing / pivot / Fibonacci via delta, tighten-only), block cleared by
  a new setup on a different pivot level. Tests: `tests/test_tsl_v2.py`
- [x] Fyers backtest replays the live engine: `ADAPTIVE_TSL` and `ADAPTIVE_TSL_V2` rules in Phase 2
  (`scenario_lab/lab/adaptive.py`). Missing in Fyers: EM, direction, intensity, AMD, bid/ask, VIX, breadth
- [ ] Switch `TSL_V2_MODE=active` only after the shadow fields and the Fyers comparison support it
- [ ] `TSL_MODE=active` (real paper re-entries + enforced blocks) after shadow re-entries look sensible

### B. Circuit Breaker (doc ~4717–4950)
- [x] Prototype caps: ₹4,500 daily, ₹1,500 per trade, max 5 entries/day, halt after 3 consecutive losses (S) — `CircuitConfig` defaults, `CB_MAX_ENTRIES_PER_DAY` / `CB_MAX_CONSECUTIVE_LOSSES`
- [x] Daily P&L net of brokerage/charges; toggle realized-only vs realized + unrealized; critical-fault response toggle (S) — `CB_PNL_BASIS`, `CB_PNL_NET_OF_CHARGES`, `CB_CRITICAL_FAULT_RESPONSE`
- [x] Extra hard limits: max order qty/value, capital deployed, correlated loss, total open risk (S–M) — `check_limits` / `check_orders`
- [x] 7-state machine: ARMED, WARNING, TRADING_HALTED, EMERGENCY_STOP, RECONCILING, LOCKED, RECOVERY_CHECK (M) — old `TRIPPED` docs map onto it; `legacy_state` kept in `md:circuit:state`
- [x] Recovery check before reset (orders, positions, data freshness, risk budget, engine health) + authorised reset (M) — `--reset --who --why`, `CB_OPERATORS`, `CB_RESET_PIN`
- [x] Fault monitor: stale market feed by default, NaN/invalid prices, clock skew, lot-size violations, exit engine stopped with open positions, duplicate commands (M) — `app/circuit_faults.py`
- [x] Dashboard: circuit state panel + manual kill button recording who/when/why; alert channel (M) — sidebar panel, `md:circuit:commands`, `md:alerts`
- [x] Three-way broker reconciliation + cancel verification (L) — `app/circuit_reconcile.py`; live view is read-only SmartAPI orderBook + position, paper / shadow use the ledger. Still needs a live run once the static IP is registered
- [x] Startup grace (2026-12-07): a stale feed or a missing ICARE heartbeat right after the breaker starts only blocks entries (WARNING, clears by itself); the latched TRADING_HALTED needs > `CB_FEED_DEAD_SEC` / `CB_RISK_DEAD_SEC` (300 s) of silence counted from the breaker start — the 2026-12-04 false trip
- [x] Risk engine (ICARE) liveness (2026-12-07): heartbeat `md:icare:heartbeat` → `RISK_ENGINE_STOPPED` (stale 60 s = block, dead 300 s = halt), also checked before reset — `CB_RISK_STALE_SEC` / `CB_RISK_DEAD_SEC` / `CB_RISK_HEARTBEAT_KEY`
- [x] Redis shuts down cleanly (2026-12-07): `stop_grace_period: 120s` in `docker-compose.yml` (was SIGKILLed after 10 s, cause of the 2026-12-07 AOF repair)
- [ ] **Operator:** reset the halt still latched from 2026-12-04 before the next session: `python run_circuit_breaker.py --reset --who <name> --why "false STALE_FEED trip at startup 2026-12-04"`
- [ ] Failure drills (feed loss, ICARE kill, Redis restart) during market hours

### C. Risk Management + Slippage (doc ~4950–5460)
- [x] Volatility multiplier table: Low 0.8 / Normal 1.0 / High 0.7 / Extreme 0–0.4 or block, plus time-to-expiry / theta sizing — `app/risk_management.py`, on by default in ICARE (`RISK_VOL_REGIME_SIZING`); regime = most severe of `md:vol:regime:latest` / `md:vix:latest` / expected move %. Old Module 17 factor still opt-in (M)
- [x] Risk per lot includes charges + slippage buffer — `risk_management.risk_per_lot` used by ICARE, presize and capital_alloc (S)
- [x] Correlation engine; reserve capital for pending orders — `app/correlation_risk.py` (daily-return ρ from `md:candles:1d`, sector fallback) caps correlated premium; executing approvals reserve margin + stop risk in ICARE (M)
- [x] One deployable-budget formula for ICARE and the Capital Allocation Engine (2026-12-07): B_new = min(available - reserve, available x U_max), reserve on total capital — `risk_management.deploy_budget`
- [x] Allocation score from the Trade Ranking view: rank score x EV-per-risk edge (net of charges + slippage) x decision / correlation factor (2026-12-07) — `capital_alloc.allocation_score`
- [ ] Review the shadow `deploy_budget` / `score_alloc` numbers in md:icare after a few paper sessions, then decide `ICARE_DEPLOY_MODE` / `ICARE_SCORE_ALLOC_MODE=enforce`
- [x] Fresh funds + margin re-check right before each order / slice — `app/order_executor/funds_guard.py` hooked before every PLACE; live needs a fresh, error-free broker snapshot (S)
- [x] Low-capital mode: report the capital shortfall — ICARE `capital_shortfall` + LOW_CAPITAL flag; capital_alloc minimum-affordable-lot fallback + shortfall (S)
- [x] Slippage: dynamic limit `min(policy, trade economics, liquidity)`, reject stale quotes, slice recommendation — `slippage_estimator.evaluate_execution` (M)
- [x] Slippage: join estimate to actual fill → estimation error + recalibration — `app/slippage_calibration.py`, `md:slippage:fill_error`, `md:slippage:calib:{bucket}` (M)
- [x] ICARE reads the section E classifier `md:vol:regime:latest` (`RISK_VOL_REGIME_KEY`); India VIX (`md:vix:latest`) still needs a feed subscription

### D. Greeks regime, trade structuring, signals (doc ~1046–2675)
- [x] Greeks Phase 4 **Markdown** (put delta ↑, call delta collapse, put OI ↑) (M) — `app/greeks_regime.py` (`markdown_rule`, MARKDOWN regime), `run_greeks_regime.py` → `md:greeks:regime:latest:{SYM}`
- [x] 4-phase weighted scoring matrix + outputs (accumulation probability, breakout readiness, trend strength, exit readiness) + Greeks Participation Score (M) — `app/greeks_regime.py`; GPS adjusts Expected Move confidence (`confidence_adjusted` in `md:expected_move:latest:{SYM}`)
- [x] Trade Structuring rejects: confidence < 60, expected move < 0.5 %, delta > 0.85, IV too high; strike tier by move (>1.5 % ITM, >0.5 % ATM); SL below structure level (S–M) — `app/trade_structuring.py`, wired in `run_strike_select.py` (`TRADE_STRUCT_MODE=enforce|shadow|off`, `ts_*` fields)
- [x] Vacuum-zone publisher for the Expected Move ×0.4 multiplier (currently always None) (M) — `app/vacuum_zone.py`, `run_vacuum_zone.py` → `md:vacuum:latest:{SYM}`, read by `run_expected_move.py`
- [x] Volume-weakening exit; market-breadth gate at entry; Trade Ranking NO_TRADE veto on weak trend / high vol (S each) — `app/volume_weakening.py` → `md:exit:volume_weakening` (+`:latest:{SYM}`, published by `run_volume_analyzer.py`; the exit engine counts it as an exhaustion signal); `breadth_gate` in `app/entry_trigger.py` (`ENTRY_BREADTH_GATE=oppose|strict|off`); `trend_vol` gate `WEAK_TREND_HIGH_VOL` in `app/trade_ranking/portfolio.py`
- [x] Learning buckets add IV / OI / bid-ask / volume dimensions; ICARE correlation input (S–M) — `app/learning_keys.py` (`bucket_key_ext`, 4-part keys unchanged), `app/correlation.py` + `run_correlation.py` → `md:correlation:latest:{SYM}` (ICARE uses it as the intraday fallback, see Integration)

### E. Portfolio Intelligence (doc ~5460–5720)
- [x] Breadth upgrade: data freshness + coverage, (A−D)/(A+D), 1/5/15-min and sector breadth, divergence (M) — `app/portfolio_intel/breadth.py` → `md:portfolio:breadth:latest`
- [x] Volatility-regime classifier (low / normal / high / extreme vs own history; VIX, IV, realised vol) (M) — `app/portfolio_intel/volatility.py` → `md:vol:regime:latest` (`risk_multiplier`, `allow_new_entries`, `min_score` for risk sizing)
- [x] Recommender snapshot APPROVE / REDUCE_SIZE / WAIT / REJECT with reason codes, dynamic position count, deployable capital (M) — `app/portfolio_intel/recommender.py`, worker `run_portfolio_intel.py` → `md:portfolio:intel:latest` / `md:portfolio:intel:stream`
- [x] Streamlit "Portfolio Intelligence" panel (M) — `app/portfolio_intel/panel.py`
- [x] Historical intelligence: analogues, walk-forward validation, calibration, drift monitor (L) — `app/portfolio_intel/historical.py`, `scripts/portfolio_intel_report.py` → `md:portfolio:intel:model` (gives real answers only once closed trades and archived intel snapshots build up; India VIX is not subscribed yet, so VIX is optional)

### F. AI Trade Journal (doc ~5723–5989)
- [x] Record premium path with timestamps of max/min, bid/ask/depth snapshots, indicator context, post-exit observation window (M–L)
- [x] Event log + database tables (trades, trade_events, snapshots, parameters, outcomes, counterfactual exits, predictions, model versions, data quality) (L)
- [x] Counterfactual exit replay (A/B trail settings on identical paths) with expectancy, drawdown, MFE capture, cut-short winners (L)
- [x] Exit probabilities P(+20/40/60/100 % before stop) and expected net P&L per exit rule (L)
- [x] Parameter recommendation → validation → approval flow; per-trade learning report (M–L)
- [x] (Spec calls it future) profit-lock + runner two-layer exit (M)
  - Done in `app/journal_engine/` + `run_journal_engine.py` (SQLite `JE_DB_PATH`; profit-lock is replay-only, `JE_PROFIT_LOCK_ENABLED=0` by default; approvals via `--paper/--approve/--reject`, never auto-applied)

---

## ⏳ Needs live account / market time (cannot be finished in code alone)

- [ ] Register a static IP with Angel One, then enable live trading (`EXEC_LIVE_ENABLED=1`) — DECISION.md §7 X-Q11
- [ ] Order-update WebSocket, live exit path E17, and the 1-lot live check of modify-quantity (P29)
- [ ] Run the full pipeline against live Redis during market hours; replay the 2026-09-21 archive in shadow mode (P22, P30)
- [ ] Turn on `STRIKE_USE_LEARNING=1` once `md:learning:strike_stats` has ≥ 50 samples per bucket
- [ ] Check that the SNAP_QUOTE feed fills `upper_circuit_limit` / `lower_circuit_limit` (add-on 1)
- [x] `CB_EMERGENCY_EXIT=1` enabled in `.env` (2026-12-07)
- [ ] Decide whether to enable `ICARE_VOL_RISK_BASELINE_PCT` (off by default)
- [ ] Add critical worker streams to `CB_HEARTBEAT_STREAMS` once you know which run steadily

## Trade Journal (Module 20) on Fyers history (2026-12-07) — JOURNAL_FYERS_TEST_PLAN.md

- [x] Phase 2: PROFIT_LOCK (lock + runner, 2-lot) rule, live odds labels per rule, report vs ADAPTIVE_TSL
- [x] Phase 2b `scenario_lab/phase2b_exit_learning.py`: breadth / sector / index-proxy / vol-regime context,
      odds + calibration, verdicts vs ADAPTIVE_TSL per scope (ALL / LIVE_GATES / AI_TOP) x condition,
      locked final period, evidence SQLite in the journal schema; run by run_all.py after 4b; client bundle rebuilt
- [x] Live: `run_journal_engine.py --backtest [--all]` reads the evidence read-only (BACKTEST_EVIDENCE)
- [ ] **Client:** full run (send back reports/ incl. backtest_evidence.sqlite3 + data/runs/)
- [ ] Copy the returned evidence to `angel_md_redis/data_lake/journal/`, review VALIDATED rules, choose paper tests
- [ ] Optional: dashboard panel for the evidence; IV 15-min change as a condition (Phase 1 field)

## Portfolio Intelligence follow-up (2026-12-07)

- [x] Recommender uses the shared deployable-budget rule (same as ICARE / Capital Allocation)
- [x] Vol history backfilled for all 20 configured symbols (data_lake 1-min, one day)
- [x] Correlation-based candidate limit using ICARE's daily-return model (sector rule kept)
- [x] Stress test: gap through stops + worst correlated cluster -> REDUCE_SIZE warnings
- [ ] Richer vol history from the Fyers 2-year eq_1m dataset once downloaded
- [ ] AI model (`scripts/portfolio_intel_report.py --publish`) once >= 40 closed paper trades exist
- [ ] Universe is 20 symbols (symbols.txt), not 210+: widen only with the user's go-ahead

## Slippage Estimator follow-up (2026-12-07)

- [x] Only live fills train md:slippage:calib:* (paper / shadow -> md:slippage:sim_calib:*, never applied)
- [x] Slippage re-check before every re-price and later slice, for the remaining lots (executor)
- [x] Expiry-day / high-volatility calibration buckets (|EXP / |HV) with fallback to the base bucket
- [x] Spread cost and slippage beyond the quote recorded separately on every fill
- [ ] **Operator:** with Redis up, run once `python run_slippage_estimator.py --move-calib-to-sim`
- [ ] Review SLIPPAGE_CHECK / SLIPPAGE_RECHECK decisions after a few paper sessions, then decide `EXEC_SLIPPAGE_GATE_MODE=enforce`

## Integration (2026-11-17)

- [x] Slippage: exit (SELL) estimates at `md:exec:exit_request` (reference = bid; stale quote = no estimate), joined to executor exit reports (`md:exec` EXIT_REPORT / `md:exec:exit_fill`) -> `md:slippage:fill_error` kind=EXIT + SELL calibration buckets; urgent exits in separate `|URGENT` buckets — `app/slippage_exit.py`, `run_slippage_estimator.py`
- [x] `run_derivs_poller.py` publishes `md:oi:futures:latest:{SYM}` (near+next-month futures build-up via REST getMarketData FULL, 5-min window) and `md:vix:latest` (India VIX, token 99926017); verify live that `opnInterest` is populated for NFO futures and tune `DERIVS_OI_CHG_PCT_MIN` / `DERIVS_PRICE_CHG_PCT_MIN`
- Portfolio Intelligence is now enforced at entry in ICARE (`app/portfolio_intel/gate.py`, `PI_GATE_MODE=enforce|shadow|off`): recommender REJECT / `allow_new_entries=false` block, WAIT holds, REDUCE_SIZE cuts whole lots (`PI_GATE_REDUCE_FACTOR`, recommender lots cap), `risk_multiplier` folds into M_vol as min(spec table, multiplier) so the vol cut is applied once; stale/missing docs (`PI_GATE_MAX_AGE_SEC` 120) pass flagged `PORTFOLIO_INTEL_UNCHECKED` (`PI_GATE_ON_STALE=block` to hold); `min_score` raises Trade Ranking's TAKE threshold; exits untouched. ICARE correlation now falls back to the fresh 1-minute matrix from `run_correlation.py` (≥ `RISK_CORR_INTRADAY_MIN_SAMPLES` bars) before the sector proxy, daily stays primary, per-pair source in `correlation_detail.sources`.

## Since 2026-11-21

- [x] Cleanup: shared helpers in `app/utils`, `app/redis_store`, `app/microstructure`, `app/stream_archiver` (116 copies removed); per-stream archiver scripts folded into `run_archiver_layers.py`
- [x] Greeks poller: request pacing (`GREEKS_PER_REQUEST_SLEEP`) and a retry after Angel's "exceeding access rate"
- [x] Momentum shortlist: `app/momentum_scan.py`, `run_momentum_scan.py` → `md:momentum:shortlist`, `GET /scan/momentum`; ICARE gate `MOMENTUM_GATE_MODE` (shadow by default)
- [x] Slippage gate in the executor: `app/order_executor/slippage_gate.py`, `EXEC_SLIPPAGE_GATE_MODE` (shadow by default); limit price rounded to the contract tick
- [x] ICARE capital budget (spec 18.3 / 18.4 / 18.9): reserve + `U_max` deploy budget (`ICARE_DEPLOY_MODE`), score-weighted share (`ICARE_SCORE_ALLOC_MODE`), both shadow by default
- [x] Backtesting: paper forward test (`backtest/start_paper_forward.sh`), full-day replay on a separate Redis under libfaketime (`backtest/run_replay.sh`), daily report with would-block vs allowed P&L per shadow gate (`backtest/daily_report.py`); ScripMaster archived daily
- [x] XHTML dashboard `dashboard.xhtml`, served by the API at `GET /ui`

## ⏳ Shadow gates to promote to `enforce`

Each one logs what it would do but does not block yet. Switch it on only after `backtest/daily_report.py` shows its would-block trades lose money over enough paper-forward days.

- [ ] `MOMENTUM_GATE_MODE`
- [ ] `EXEC_SLIPPAGE_GATE_MODE`
- [ ] `ICARE_DEPLOY_MODE` and `ICARE_SCORE_ALLOC_MODE`
- [ ] `EXIT_ENGINE_MODE=active` (the exit engine currently decides in shadow)
- [ ] `TRADE_STRUCT_MODE` and `PI_GATE_MODE` already default to `enforce`: confirm the deployed `.env` does not override them
