# Option Rider — Backtest + AI Model on Fyers Data

## Complete guide for the person running it

Written 2026-12-07 (updated the same day: lower memory, parallel Phase 2, slim install, outputs section;
later: **Phase 2b exit learning** — exit rules vs the live adaptive stop per market condition, see §6, §7).
Code: `option_rider_phase1.zip`, made by `scenario_lab/make_client_bundle.sh`.
Background and design reasons: `AI_LEARNING_AGENT_PLAN.md`; exit learning (Phase 2b): `JOURNAL_FYERS_TEST_PLAN.md`.

---

## 0. What this does, in one paragraph

It takes two years of 1-minute stock and option data (Fyers) and replays the Option Rider
entry rules minute by minute, exactly as the live algo would have seen the market. Every
time the rules fire, it "buys" five nearby strikes, but only on minutes where a real trade
happened. It then follows each option's price to the end of the day and tries several
stop-loss / trailing-stop rules on the same price paths, after brokerage, taxes and the
bid/ask spread. From those thousands of past trades it trains an AI model that predicts
which signals and strikes are worth taking. The model is tested only on months it never
saw. Finally, a portfolio backtest compares "take every signal" vs "today's live filters"
vs "AI-picked". Phase 2b then asks the trade-journal question: for each kind of setup and market
condition (trend, market breadth, sector, volatility, expiry, IV, ...), which exit rule keeps the most
money compared with the trailing stop the live algo uses today, on trades it never saw, confirmed once
on a final period that was locked away from every choice.

Everything runs **offline**:
- no broker login and no passwords;
- no Redis;
- it never places an order.

**The AI does not trade.** It produces a model plus reports. A person decides whether the
model moves to paper testing.

---

## 1. What you need

| Item | Detail |
|---|---|
| Computer | Windows 10/11, Linux or macOS. 8+ CPU cores, **16 GB RAM** (32 GB comfortable), **40 GB free disk** |
| Python | **3.11 or newer** (tested on 3.11 and 3.14). Windows: tick "Add Python to PATH" while installing |
| Code | `option_rider_phase1.zip` (about 1.5 MB). Unzip anywhere, e.g. `D:\option_rider_phase1` |
| Data | The Google Drive folder **`fyers`**, about 11 GB (see step 2) |

---

## 2. Get the data

Download the shared Google Drive folder `fyers` to a local disk. It must look like this:

```
fyers/
  eq_1d/    HDFCBANK.parquet ...
  eq_1m/    2024-12/HDFCBANK.parquet ... 2026-11/...
  fut_1m/   <expiry>/HDFCBANK.parquet ...
  opt_1m/   <expiry>/HDFCBANK.parquet ...
```

There are two ways to get it:
- **Google Drive for Desktop.** Right-click the folder, choose *Available offline*, and wait for the sync to finish.
- **Drive website.** Open the folder, select `eq_1d eq_1m fut_1m opt_1m`, click **Download**, and unzip all the parts into one `fyers` folder.

You can leave out `fno_full`: it is mostly empty.

---

## 3. Install (once, about 5 minutes)

Only six packages are installed (`scenario_lab/requirements-client.txt`):
- numpy, pandas, pyarrow;
- scikit-learn, lightgbm;
- tzdata.

No broker, Redis or web packages are needed.

**Windows (PowerShell)**
```powershell
cd D:\option_rider_phase1
py -3 -m venv venv
venv\Scripts\pip install -r scenario_lab\requirements-client.txt
```

**Linux / macOS**
```bash
cd ~/option_rider_phase1
python3 -m venv venv
venv/bin/pip install -r scenario_lab/requirements-client.txt
```

**Check the install.** This takes 15 seconds; every test should end in `OK`.

Windows:
```powershell
cd scenario_lab
..\venv\Scripts\python -m unittest discover -s tests -t .
```

Linux / macOS:
```bash
cd scenario_lab
../venv/bin/python -m unittest discover -s tests -t .
```

---

## 4. Quick trial first (about 5 minutes)

Run two stocks end to end to prove everything works on this machine:

Windows:
```powershell
cd scenario_lab
..\venv\Scripts\python run_all.py --raw "D:\fyers" --symbols HDFCBANK,INFY --min-train-months 1
```

Linux / macOS:
```bash
cd scenario_lab
../venv/bin/python run_all.py --raw ~/fyers --symbols HDFCBANK,INFY --min-train-months 1
```

It must print, in this order:
- `===== Phase 1 ...` through `===== Phase 4b finished`, then `===== Phase 2b finished`;
- then `All phases done.`

> The trial numbers mean nothing: two stocks are far too little data.
> It only proves the machine works.

---

## 5. The full run

Delete the trial results first, so they do not mix with the full run: remove the folders
`scenario_lab/data/setups`, `data/labels` and `data/models`. Then:

Windows:
```powershell
..\venv\Scripts\python run_all.py --raw "D:\fyers"
```

Linux / macOS:
```bash
../venv/bin/python run_all.py --raw ~/fyers
```

**Expected time** on an 8-core laptop is roughly 1–2 hours in total. Phases 1 and 2 are the longest.
Phase 2b (runs last) adds roughly 30–60 minutes on the full data (estimate: 9 s for 4,000 trial entries).
The adaptive trailing-stop replay makes Phase 2 about 3–4 times slower. To skip it, run Phase 2 separately
with `python phase2_labels.py --no-adaptive`.

**Memory.** Each worker keeps one stock and one option expiry in memory at a time, about 150–300 MB.
- 16 GB RAM: the default number of workers is fine.
- 8 GB RAM: add `--workers 4`.

**If it stops** (power cut, error), run the same command again. Finished work is skipped.

**To redo only the later phases**, for example after changing an option: add `--from 2`
(or `3`, `4`, `4b`, `2b`). Phase 2b runs **last** (after 4b), because one of its groups is the AI's picks;
`--from 2b` runs only Phase 2b.

**Keep `data/runs/`** between runs: `data/runs/final_lock.json` records when the final test period was
first looked at. If later runs look at it with different settings, the report says its result is optimistic.

### Useful options

| Option | Meaning | Default |
|---|---|---|
| `--workers 12` | stocks processed in parallel (Phases 1 and 2) | CPU cores − 1 |
| `--symbols A,B` | only these stocks | all with option data |
| `--min-train-months 6` | months of history before the first test month | 3 |
| `--base SL15_T10` | the exit rule the AI learns | SL15_T10 |
| `--from 2` | start from this phase | 1 |

Each phase also has its own script with more options (`python phase2_labels.py --help`, etc.).
Phase 2b options (`python phase2b_exit_learning.py --help`): `--final-from 2026-09-01` (start of the locked
final period; default the last 1–3 months), `--scopes ALL,LIVE_GATES,AI_TOP`, `--fields side,trend,...`
(market conditions to split by), `--min-bucket 100` (smallest group reported), `--rebuild-context`.

---

## 6. What each phase does

| Phase | Script | Reads | Writes | What it means |
|---|---|---|---|---|
| **1** Clean + replay | `phase1.py` (`curate_fyers.py` + `replay_fyers.py`) | `fyers/` | `data/setups/` + `reports/fyers_quality.md`, `replay_summary.md` | Cleans the files. Every minute, rebuilds Supertrend (30/10/5/1m, 3 of 4 agree) + EMA 9/26 + pivot break with the live algo's own code. When the core rule fires, it "buys" ATM−2..ATM+2 at the next minute that really traded, then records each option's price until 15:30. Also saves the stock's minute context (ATR, Supertrend, EMA, swings) for the adaptive-stop replay. |
| **2** Labels + exit rules | `phase2_labels.py` | `data/setups/` | `data/labels/parts/` (per stock: labels, results, prob), `data/labels/labels.parquet`, `reports/phase2_exit_policies.md` | Replays 7 fixed stop-loss / trailing-stop rules, the **profit-lock + runner** rule (`PROFIT_LOCK`: from +40 % half the lots trail 8 %, the other half trail 12 % while the Supertrend still backs the trade; replayed on 2 lots, ₹ per lot) **plus the live algo's adaptive trailing stop** (`ADAPTIVE_TSL`, and the new version `ADAPTIVE_TSL_V2`) on the same price paths, with costs (Angel charges + 0.5 % half-spread each way, 60-minute time stop, 15:20 cut-off). Marks every entry win / loss and whether +20/40/60/100 % came before the stop, and per rule the live journal's odds labels (stop touched, +m % reached, profit given back / kept). Compares every rule with the base rule **and with `ADAPTIVE_TSL`** (what runs live). |
| **3** Baselines | `phase3_baselines.py` | labels | `reports/phase3_baselines.md` | Simple models (overall win rate, bucket win rates, logistic regression), scored month by month on unseen months. Answers: do the signals carry any information at all? |
| **4** AI model | `phase4_model.py` | labels | `data/models/ai_<date>_<id>/`, `oos_predictions.parquet`, `reports/phase4_model.md` | LightGBM win-probability model + expected-return model, calibrated, explained (which inputs matter), checked per stock / side / strike / month. Gives a **verdict** (below). Saves the final model. |
| **4b** Backtest | `phase4b_backtest.py` | Phase 4 predictions + labels | `reports/phase4b_backtest.md`, trade lists, `backtest_equity.csv` | Portfolio simulation over unseen months only: Rs 5 lakh capital, max 5 open, 1 lot each, one position per stock, 2 % daily loss stop. Compares ALL signals vs LIVE gates vs AI-picked. |
| **2b** Exit learning (runs last) | `phase2b_exit_learning.py` | Phase 2 parts + labels, `data/candles/tf=1m` (all stocks), Phase 4 predictions | `reports/phase2b_exit_learning.md` + 3 CSVs, `reports/backtest_evidence.sqlite3`, `data/context/`, `data/labels/exit_prob.parquet`, `data/runs/<run>/manifest.json` | The trade-journal test. (1) Builds market context from every stock's 1-minute closes: breadth, sector breadth, an equal-weight 216-stock index (Fyers has no NIFTY), each stock's volatility regime; all read only from bars closed before the decision. (2) Splits time: a **development** period and a **locked final period** (default the last 1–3 months) that is never used to choose. (3) Odds per rule and condition (stop, +20/40/60/100 %, target before stop, profit given back / kept, average and worst-10 % result, share of profit from +100 % trades). (4) Checks the odds on later trades (Brier score). (5) Every rule vs `ADAPTIVE_TSL` per entry group (ALL signals, LIVE_GATES, AI_TOP) and per condition: holdout + walk-forward, the live journal's own test; a pass must then repeat on the final period. (6) Writes the evidence in the live journal's table layout, in a separate file. |

---

## 7. How to read the results

### `reports/phase4_model.md` — the verdict

| Verdict | Meaning | Next step |
|---|---|---|
| **ACCEPTED** | AI beats the simple models on unseen months **and** its top-scored trades make money after costs | Phase 5: shadow scoring in the live pipeline, paper only |
| **BETTER_BUT_NO_EDGE** | AI ranks trades better, but even its best trades lose after costs | Do not trade from it. Fix the strategy (exit rules, filters) or add data first |
| **REJECTED** | AI is not better than the simple models | Keep the simple rules; do not use the model |

Words used in the reports:
- **AUC**: 0.50 is a coin flip; 0.55+ is useful; 0.60+ is good for trading data.
- **top20_expectancy_pct**: the average net % if you took only the best 20 % of signals each month. This is the number that pays.
- **brier**: lower means better probabilities.
- **calibration table**: "predicted 60 %" should win about 60 % of the time.
- **What drives the score**: the inputs the model relies on most.

### `reports/phase4b_backtest.md`

Compare the three strategies on:
- `net_rs`;
- `max_drawdown_rs`;
- `profit_factor` (above 1 = profitable);
- `win_rate`;
- `daily_sharpe_ann`.

### `reports/phase2_exit_policies.md`

Shows which stop-loss / trailing-stop rule kept the most money on the same trades. A rule
is only recommended when it also wins on the later, unseen 30 % of trades. The last section
compares every rule with `ADAPTIVE_TSL`, the trailing stop the live algo uses today.

### `reports/phase2b_exit_learning.md` — exit rules per market condition

| Section | Read it as |
|---|---|
| 1. Rules that passed | The only recommendations: better than `ADAPTIVE_TSL` on unseen development trades (by ≥ 0.5 % per trade, t ≥ 2, wins most walk-forward folds, drawdown within limit) **and** again on the locked final period (95 % interval above 0). Each is one sentence: "For setup scope ALL / trend=STRONG, rule X produced better out-of-sample net expectancy than ADAPTIVE_TSL (…). Evidence strength: sufficient. Recommended action: paper test." Below: rules that passed development but **not** the final period (not recommended), and how many such comparisons could pass by luck alone |
| 2. Every rule vs ADAPTIVE_TSL | All entries, per entry group: average difference per trade, 95 % interval, t, walk-forward wins |
| 3. Odds per rule | Chance of the fixed stop, of +20 / +40 % before the stop, of giving back half an open profit, average and worst-10 % result, share of profit from +100 % trades |
| 4. Best rule per condition | Leads; only `VALIDATED` rows are recommendations |
| 5. Calibration | Are the odds right on later trades? Lower Brier = better; "best field" = the market condition that predicts best |

Status words: **VALIDATED** = paper-test candidate; **INSUFFICIENT_EVIDENCE** = keep collecting;
**REJECTED** = significantly worse, or better but too small / failed walk-forward, drawdown or the final period.
On the 3-stock trial: 567 comparisons, 3 passed (all `SL15_TGT40` in narrow conditions). That is too
little data to act on; it shows the format.

---

## 8. What you get after the run

Everything is written inside `scenario_lab/`. There are three groups.

### 8.1 Reports to read: `reports/` (small; open the `.md` files in any text editor, the `.csv` files in Excel)

| File | What it shows |
|---|---|
| `fyers_quality.md` / `.csv` | Data health per stock and expiry: missing days, missing Greeks, tiny (stub) files skipped, any files that failed |
| `replay_summary.md` / `.csv` | Per stock: days replayed, how many times the entry rule fired, how many strikes were really entered |
| `phase2_exit_policies.md` / `.csv` | The 7 fixed stop-loss / trailing-stop rules, `PROFIT_LOCK` and the 2 adaptive trailing stops on the same trades: win rate, average net %, total ₹, drawdown. Also whether each rule beats the base rule, and the live `ADAPTIVE_TSL`, on the later, unseen 30 % of trades |
| `phase2b_exit_learning.md` | Exit rules vs the live adaptive stop per entry group and market condition, with the locked final-period check (see §7) |
| `phase2b_verdicts.csv` | Every rule × entry group × condition comparison: difference per trade, interval, t, walk-forward, final-period result, status, sentence |
| `phase2b_exit_probability.csv` | Odds per rule × entry group × condition with 95 % intervals |
| `phase2b_calibration.csv` | How well the odds predicted later trades (Brier), per rule |
| `backtest_evidence.sqlite3` | The same results in the live trade journal's table layout (a few MB), for our live machine |
| `phase3_baselines.md` | Whether simple models (overall win rate, win rate per group, logistic regression) predict anything on unseen months |
| `phase4_model.md` | **The main result** (detail below) |
| `phase4b_backtest.md` | Portfolio backtest with ₹5 lakh: ALL signals vs LIVE filters vs AI-picked, overall and month by month |
| `backtest_trades_ALL_ATM.csv`, `backtest_trades_LIVE_GATES_ATM.csv`, `backtest_trades_AI.csv` | Every simulated trade: stock, date, strike, entry and exit time and price, exit reason, ₹ profit or loss after charges |
| `backtest_equity.csv` | Daily equity for each strategy (chart it in Excel) |

`phase4_model.md` contains:
- the **verdict**: ACCEPTED, BETTER_BUT_NO_EDGE or REJECTED (see §7);
- AUC and calibration;
- the profit of the top 20 % of trades;
- the inputs that drive the score;
- results split by stock, side, strike and month.

**Example: `phase4b_backtest.md` on our 3-stock trial.** This is far too little data, so it only shows the format:

| strategy | trades | win rate | net ₹ | profit factor | max drawdown ₹ |
|---|---|---|---|---|---|
| ALL_ATM | 280 | 32 % | −66,073 | 0.63 | −75,341 |
| LIVE_GATES_ATM | 40 | 20 % | −18,794 | 0.36 | −23,262 |
| AI | 0 | – | – | – | – |

### 8.2 The trained AI model: `data/models/` (a few MB)

| File | What it is |
|---|---|
| `ai_<date>_<id>/classifier.txt` | Predicts the chance that a signal + strike wins |
| `ai_<date>_<id>/regressor.txt` | Predicts the expected net % (used to choose the strike) |
| `ai_<date>_<id>/meta.json` | Model version, its inputs, calibration and training settings |
| `LATEST` | Name of the newest model folder |
| `oos_predictions.parquet` | The prediction for every past trade, made only by a model that had not seen that month |

### 8.3 Working data (large, stays on this computer)

| Folder | What it is |
|---|---|
| `data/candles/`, `data/options/` | Cleaned copies of the Fyers data |
| `data/setups/` | Every signal found, with the option price paths after entry |
| `data/labels/labels.parquet` | Every entry with its result under all 10 exit rules (7 fixed + profit-lock + 2 adaptive) |
| `data/labels/exit_prob.parquet` | Phase 2b odds per rule × entry group × condition |
| `data/context/` | Market breadth per minute and each stock's daily volatility regime (rebuilt only when candles change) |
| `data/journal/backtest_evidence.sqlite3` | Phase 2b evidence (copied to `reports/`) |
| `data/runs/<run>/manifest.json`, `data/runs/final_lock.json` | What each Phase 2b run used (settings, periods, code version, row counts) and when the final period was first looked at. Keep this folder |
| `data/manifest/` | Which files were processed (so a re-run skips finished work) |

**There are no trading signals and no orders.** The run produces only reports and a model file.

---

## 9. What to send back

Zip and share (e.g. via Drive):

1. `scenario_lab/reports/`: everything, small (includes `backtest_evidence.sqlite3`).
2. `scenario_lab/data/models/`: the trained model, a few MB.
3. `scenario_lab/data/runs/`: the Phase 2b run records, tiny.
4. Optional: `scenario_lab/data/labels/labels.parquet`, the full labelled dataset, for deeper analysis.

Do **not** send `data/raw`, `data/candles`, `data/options` or `data/setups` (large copies of the Fyers data).

---

## 10. Known limits (written in the reports too)

- Fyers 1-minute data has **no bid/ask or order book**:
  - spread is modelled as 0.5 % of the premium on each side;
  - liquidity is judged by option volume, OI and how often the option traded.
- Options exist for about **95 of 216** stocks. RELIANCE, TCS, SBIN, ITC, BAJFINANCE, NIFTY and BANKNIFTY have no option data.
- The live algo's OI-positioning, Greeks-phase and market-breadth gates are not reproduced. HTF and volume gates are recorded as yes/no features.
- Phase 2b's market breadth and "index direction" come from the downloaded stocks' 1-minute closes (equal
  weight; Fyers has no NIFTY / BANKNIFTY candles). No PCR, India VIX or order-book context. The volatility
  regime needs about 60 sessions of history per stock, so the first months show `UNKNOWN`.
- Many conditions × rules are compared, so some pass by luck: Phase 2b counts them, and only rules that also
  pass the locked final period are recommended.
- `PROFIT_LOCK` needs 2 lots to split; it is replayed on 2 lots and its ₹ are per lot.
- Stops are tested on each minute's **low** and **close**, never its high (conservative). Real fills can still differ.
- The adaptive trailing stop is the live engine's own code, but Fyers has no expected move, direction score,
  volume intensity, AMD phase, bid/ask, India VIX or market breadth. The engine works with what it has
  (Supertrend, EMA, ATR, Greeks, swings, pivots, Fibonacci), so live results can differ.
- Lot sizes are today's (`lab/lot_sizes.json`). They only affect the rupee charges.
- Tested on Linux with Python 3.11 and 3.14, with pandas 2.3 and 3.1 (identical results). The code avoids
  Windows pitfalls (UTF-8 files, parallel workers), but it has not yet run on a real Windows machine: do the
  §4 trial first.
- Past results do not guarantee future returns. Nothing here changes the live algo by itself.

---

## 11. Troubleshooting

| Message | Fix |
|---|---|
| `has no opt_1m/ folder` | `--raw` must point at the folder that **contains** `eq_1d`, `eq_1m`, `opt_1m` |
| `not enough months` | Too few months downloaded. Use more data, or `--min-train-months 1` for a trial |
| `No module named lightgbm` / `sklearn` / `pyarrow` | Run the `requirements-client.txt` install line again |
| `MemoryError` / very slow / computer freezes | Lower `--workers` (e.g. 4, or 2 on 8 GB RAM) and run the same command again: finished stocks are skipped |
| `UnicodeEncodeError` on Windows | Run through `run_all.py` (it sets UTF-8), or first run `set PYTHONUTF8=1` |
| Some files `FAIL` in Phase 1 | Listed in `reports/fyers_quality.md` and `data/manifest/fyers_curated.json`. The run continues without them; send us the list |
| Want to start completely fresh | Delete the `scenario_lab/data/` folder and run again |

---

## 12. After the client: what we do (Phases 5–8, our machine)

These need the live pipeline, so they are not part of the client's run:

| Phase | What | Where |
|---|---|---|
| 5 Shadow scoring | A live worker loads the model with `lab/ai_score.py` (`AIScorer`) and records its score next to every real signal. It does not act on the score. | live pipeline, paper only |
| 6 Drift + approval | `drift_status()` compares live outcomes with predictions and cuts or disables the model if it was over-confident. A person approves each change. | live pipeline |
| 7 Go-live | One switch at a time: strike choice, then exit rule, then size cuts. Each starts on paper. | live pipeline |
| 8 Optional | Bandit over approved exit rules (paper); daily AI review summary | later |
| Exit evidence | Copy `reports/backtest_evidence.sqlite3` to `angel_md_redis/data_lake/journal/`, then `python run_journal_engine.py --backtest` (add `--all` for every status). Read-only, labelled `BACKTEST_EVIDENCE`, never mixed into the live journal, never applied. A `VALIDATED` rule goes to paper testing only after a person decides, and is approved only when live paper trades agree. | live machine |

Hard rule for every phase: the AI may only **skip** trades or **shrink** size.
- It never raises risk limits.
- It never removes the fixed stop-loss.
- It never bypasses the Circuit Breaker.
