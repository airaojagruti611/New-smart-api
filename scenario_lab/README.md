# Scenario Lab

Offline backtesting lab for Option Rider. **Separate from the live pipeline:**
its own folder, its own data (`data/`), no Redis, no orders. Safe to run while
the live pipeline is running.

It reuses the live code in `../angel_md_redis/app` read-only (Supertrend, EMA,
pivots, candle helpers, Angel login) so backtest and live compute indicators
the same way.

## Step 1 - historical data

```bash
./run.sh fetch_history.py --probe SBIN          # how far back does 1m data go?
./run.sh fetch_history.py --months 24           # 1m bars, all symbols in symbols.txt
./run.sh fetch_history.py --months 24 --symbols SBIN,TCS
./run.sh fetch_history.py --daily --years 5     # daily bars
./run.sh check_data.py                          # coverage report
```

Resumable: rerun any time, finished months are skipped (see `data/manifest/`).

### Angel historical API key (required)

Angel's historical-candle API rejects the trading key with
`AG8004 Invalid API Key`. Create a **Historical** app on the SmartAPI
portal and add its key to `New-smart-api/.env`:

```
ANGEL_HIST_API_KEY=xxxxxxxx
```

Only the lab uses it (it overrides `ANGEL_API_KEY` inside the lab process).
The live pipeline keeps using `ANGEL_API_KEY`.

## Data layout

```
data/candles/tf=1m/symbol=SBIN/2025-03.parquet   one file per month
data/candles/tf=1d/symbol=SBIN/all.parquet
data/manifest/tf=1m/SBIN.json                     fetch status per month
```

Columns: `ts_ms` (bar END, epoch ms - same as live), `o h l c v`.
Regular session only (09:15-15:30 IST).

### Use data the live pipeline already archived

```bash
./run.sh import_datalake.py      # copies angel_md_redis/data_lake 1m candles (read-only)
```

## Studies

### Volume surge: rolling-20 (live) vs time-of-day

```bash
./run.sh study_volume_surge.py
```

Scenarios are in `scenarios/volume_surge.json` - add or change variants there
(no code change). Buy%/Sell% rules come from the live `app/volume_analyzer.py`;
only the average the surge is measured against changes:

- `rolling`: average of the previous N 1m bars (what live does today)
- `tod`: average volume of the same session minute over the previous K sessions

Output: how often each flags Strong, how many Strong signals fall in the first
5 minutes, the move 5/15/30 min later in the signal's direction, hit rate, and
`lift15_bps` (Strong vs plain signal). CSV saved in `reports/`.
Underlying-only signal quality, not P&L.

Tests: `./run.sh -m unittest discover -s tests -t .`

## Next steps (not built yet)

2. Fast scenario backtester (scenario config files -> comparison report)
3. Black-Scholes modelled option premiums until real option history exists
4. Paper-forward the best scenarios with `../backtest/start_paper_forward.sh`

## Fyers dataset (AI plan Phase 1, see ../AI_LEARNING_AGENT_PLAN.md §7)

```bash
./run.sh download_fyers.py --install            # rclone -> ~/.local/bin (once)
~/.local/bin/rclone config                      # once: remote "gdrive", type drive, read-only, browser login
./run.sh download_fyers.py --dry-run            # list what would be copied
./run.sh download_fyers.py --symbols HDFCBANK   # subset; no --symbols = everything (~11 GB)
./run.sh curate_fyers.py                        # raw -> lab store + reports/fyers_quality.md
```

- Raw files land in `data/raw/fyers/<kind>/...`.
- Curated output goes to:
  - `data/candles/tf=1m|1d/` (Fyers only fills timestamps the lab lacks)
  - `data/futures/tf=1m/symbol=X/expiry=E.parquet`
  - `data/options/tf=1m/symbol=X/expiry=E.parquet`, with columns: `ts_ms contract strike cp o h l c v oi iv delta gamma theta vega traded`
- `traded=False` marks a minute with no trade (a Fyers forward-fill). Never fill a backtest order on such a bar.
- Curation is resumable: unchanged raw files are skipped (`data/manifest/fyers_curated.json`).
