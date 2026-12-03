# Backtesting Option Rider

There are two ways to test the strategy. Neither one sends a real order.

| | Option 1: paper forward test | Option 2: replay a recorded day |
|---|---|---|
| What it is | The live pipeline on today's real market, with paper fills | The whole pipeline re-run on a day from `data_lake/`, with paper fills |
| Speed | Real time, one day per day | Real time (about 6.5 h per day) |
| Needs | Nothing new | `sudo apt install faketime` and Docker |
| Best for | Building up weeks of honest results | Re-running a past day after a code or setting change |

Both write the same report (`daily_report.py`). The report shows trades, win rate, net P&L after charges, and, for each **shadow gate**, the P&L of the trades the gate *would have blocked* next to the trades it allowed. That comparison tells you which gate to switch to `enforce`.

Shadow gates: `MOMENTUM_GATE_MODE`, `EXEC_SLIPPAGE_GATE_MODE`, `ICARE_DEPLOY_MODE` and `ICARE_SCORE_ALLOC_MODE`.

---

## Option 1: paper forward test

```bash
./backtest/start_paper_forward.sh          # instead of angel_md_redis/run_all.sh
```

This loads `paper_forward.env` (`EXEC_MODE=paper`, `ACCOUNT_MODE=paper`, every gate in shadow), then starts the usual `run_all.sh`. Set `TOTAL_CAPITAL` in that file to your real account size.

Each evening, once the archivers have written the day to the data lake:

```bash
python backtest/daily_report.py --day 2026-12-07
```

After 2–4 weeks, get one report for the whole period:

```bash
python backtest/daily_report.py --day 2026-12-07..2026-12-31
```

The output goes to `backtest/reports/<day or range>/`: `report.md`, `summary.json`, and `journal.csv` / `icare.csv` / `exec.csv`.

## Option 2: replay a recorded day

```bash
./backtest/run_replay.sh 2026-09-21                 # whole day, report at the end
./backtest/run_replay.sh 2026-09-21 --to 11:30      # stop feeding at 11:30 IST
./backtest/run_replay.sh 2026-09-21 --keep-redis    # keep the replay Redis (port 6390) for inspection
```

What it does:

1. It starts a **separate** Redis in Docker on port 6390, never 6379. The image is built once from `docker/Dockerfile.redis-faketime`.
2. It sets the clock for Redis and every worker to `<day> 08:55 IST` with libfaketime. The clock runs at normal speed, so every `time.time()`, market-hours check and stream id sees the replayed day.
3. `replay_market.py prepare` loads the recorded candle history into the replay Redis (the last `--history-days` intraday days, plus all daily bars), and writes that day's ScripMaster. It also publishes `md:active_expiry`.
4. It starts the workers from `run_all.sh`, except the live-data sources and anything that writes outside the run folder: `producer`, `greeks`, `derivs`, the archivers, `cloud_mirror` and `dashboard`.
5. `replay_market.py feed` re-sends the recorded `md:ticks:eq`, `md:ticks:opt` and `md:greeks:snap` messages, each with its original id, when the faked clock reaches that moment.
6. It waits `REPLAY_SETTLE_SEC` (300 s) for end-of-day exits, then writes the report.

Everything from a run goes to `backtest/runs/<day>_<timestamp>/`: `report/`, `logs/<worker>.log`, `trade_journal.sqlite3`, `OpenAPIScripMaster.json`, `manifest.json`, `prepare.log` and `feed.log`. Settings for the run are in `replay.env`. Environment overrides: `REPLAY_REDIS_PORT`, `PYTHON`, `LIBFAKETIME`, `REPLAY_CLOCK_START`, `REPLAY_SETTLE_SEC`.

Run one replay at a time. Running one at the same time as the live pipeline is safe: they use separate Redis instances, and the replay never writes to `data_lake/`.

### Limits of a replay

- **Only recorded days**: a day needs `data_lake/stream=md_ticks_eq/dt=<day>/`.
- **Real speed**: libfaketime runs the clock at 1×. Faster speeds would break the workers' time windows.
- **Not recorded, so absent**: India VIX, futures/basis (`derivs`) and the live greeks API. Greeks come from the recorded `md:greeks:snap`. Any rule that depends on VIX or basis sees "missing" data and behaves as it does when that feed is down.
- **ScripMaster for past days**: from now on, `run_fo_universe.py` saves a dated copy of the ScripMaster each day to `data_lake/scripmaster/`, and a replay of such a day uses that exact file. For older days, the replay rebuilds the option rows from the recorded ticks, using *today's* lot size, tick and freeze quantity for each underlying. `manifest.json` and `prepare.log` warn when this happens. If NSE changed a lot size since that day, quantities will be off.
- **Fills**: the paper broker fills against the recorded quotes. Your own orders do not move the market, so results on illiquid strikes are optimistic.

## Tests

```bash
python -m pytest backtest/tests -q
```
