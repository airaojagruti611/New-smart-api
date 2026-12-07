# How to Run — Angel One Market Data Pipeline

Step-by-step guide for `smartapi_new/angel_md_redis`.

The launcher starts every worker through **Module 9 (Greeks Change)** and one parquet archiver that writes Angel One ticks **and** all layer outputs into `data_lake/` (same folder layout as Angel One data).

---

## Prerequisites

- Python 3.10+
- Docker Desktop (for Redis)
- Angel One SmartAPI credentials (API key, client code, PIN, TOTP secret)

---

## Step 1 — Go to the project folder

```powershell
cd c:\Users\Dell\Downloads\smartapi-angelone-main\smartapi-angelone-main\smartapi_new\angel_md_redis
```

---

## Step 2 — Start Redis

```powershell
docker compose up -d
```

Redis listens on `localhost:6379`.

Check it:

```powershell
docker ps
```

You should see container `md_redis`.

---

## Step 3 — Create a Python virtual environment

**Windows (PowerShell):**

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**Linux / macOS:**

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

---

## Step 4 — Configure `.env`

Create a file named `.env` in this folder with:

```env
ANGEL_API_KEY=your_api_key
ANGEL_CLIENT_CODE=your_client_code
ANGEL_PIN=your_pin
ANGEL_TOTP_SECRET=your_totp_secret

REDIS_URL=redis://localhost:6379/0

# Optional — leave blank so the client uses the public egress IP.
# Do not set 127.0.0.1 (Angel market-data REST returns AG8004 Invalid API Key).
X_CLIENT_LOCAL_IP=
X_CLIENT_PUBLIC_IP=
X_MAC_ADDRESS=
STRIKES_AROUND=10   # ATM±10 chain; Strike Intelligence Engine needs ≥ SIE_STRIKES_AROUND (5)
STRIKES_AROUND_WIDE=2   # only used when > STRIKES_AROUND: then STRIKES_AROUND covers every symbol and the leftover
                        # MAX_WS_SUBS budget widens symbols to this, in symbols.txt order (for large symbol lists)
SUBSCRIBE_MODE=SNAP_QUOTE
LOG_LEVEL=INFO
ARCHIVE_TZ=Asia/Kolkata
```

Never commit `.env` (it is gitignored).

`ARCHIVE_TZ` controls the `dt=YYYY-MM-DD` folder on disk (default UTC if unset). `run_all.ps1` / `run_all.sh` set it to `Asia/Kolkata`.

---

## Step 5 — Set symbols

Edit `symbols.txt` — one NSE symbol per line, for example:

```
RELIANCE
TCS
INFY
```

---

## Step 6 — Run the pipeline

### Option A — All services at once (Windows, recommended)

`run_all.ps1` starts Redis, every worker through Greeks Change, and the parquet archiver.

```powershell
.\run_all.ps1
```

Logs go to `logs\YYYY-MM-DD\`.  
Stop everything:

```powershell
.\stop_all.ps1
```

Restart only after `stop_all.ps1`. Do not start the old per-stream archivers (`run_archiver_all.py`, `run_archiver_signals_csv.py`) at the same time — they share the same Redis consumer group as `run_archiver_layers.py`.

### Option B — All services at once (Linux / Git Bash / WSL)

`run_all.sh` starts Redis + every worker with `nohup`.

```bash
chmod +x run_all.sh
./run_all.sh
```

Logs go to `logs/YYYY-MM-DD/` (override the base folder with `LOG_DIR`).  
Stop everything (SIGTERM, then SIGKILL after `STOP_TIMEOUT`, default 20 s; pid files from every date folder are found):

```bash
./stop_all.sh            # stop all workers
./stop_all.sh --check    # list running workers only
```

Both launchers refuse to start while workers from a previous run are still alive
(set `ALLOW_DUPLICATE_START=1` to override). `.\stop_all.ps1 -Check` lists running workers on Windows.

### Option C — Manual (separate terminals)

Open a separate terminal for each process (venv activated in each). Start **producer first**.

#### Core market data (required first)

| Order | Command | What it does |
|------|---------|--------------|
| 1 | `python run_producer.py` | WebSocket ticks → `md:ticks:eq`, `md:ticks:opt` |
| 2 | `python run_greeks_only.py` | REST greeks → `md:greeks:snap` |
| 3 | `python run_joiner.py` | Joins option ticks + greeks → `md:features:opt` |
| 4 | `python run_greeks_analyzer.py` | Greeks phase → `md:greeks:phase:signal` |

#### Candles & pivots

| Order | Command | What it does |
|------|---------|--------------|
| 5 | `python run_candles_publisher.py` | Builds 1m / 1d candles |
| 6 | `python run_candles_resampler.py` | Resamples → 5m / 10m / 30m |
| 7 | `python run_daily_pivots.py` | Prev-day pivots → key `md:pivots:prevday:{SYMBOL}` + stream `md:pivots:prevday` |

#### Modules 1–7 (signals / microstructure)

| Order | Command | What it does |
|------|---------|--------------|
| 8 | `python run_htf_trend_filter.py` | HTF D/W/M trend → CALL / PUT / NEUTRAL |
| 9 | `python run_level_entry.py` | Pivot / R1 / S1 break → level entry |
| 10 | `python run_supertrend_mtf_bias.py` | Multi-TF Supertrend bias |
| 11 | `python run_ema_cross.py` | EMA9 / EMA26 cross |
| 12 | `python run_momentum_confirm.py` | Supertrend + EMA confirm |
| 12a | `python run_momentum_scan.py` | Momentum shortlist (top stocks still moving + option following) → `md:momentum:shortlist`; see below |
| 13 | `python run_volume_analyzer.py` | 1m buyer/seller volume signal |
| 14 | `python run_market_regime.py` | Advance/decline regime |
| 15 | `python run_bidask_analyzer.py` | Bid-ask spread / liquidity |
| 16 | `python run_smart_money.py` | Smart-money signals |
| 17 | `python run_order_flow.py` | Order-flow direction + S/R |
| 18 | `python run_strike_flow.py` | Strike-level option flow |
| 19 | `python run_stock_entry_exit.py` | Stock bid-ask entry/exit |
| 20 | `python run_option_liquidity_exit.py` | Option liquidity exit |
| 21 | `python run_bidask_imbalance.py` | Bid-ask quantity imbalance |
| 22 | `python run_composite.py` | Composite bid-ask score |
| 23 | `python run_oi_analysis.py` | Open-interest buildup |
| 24 | `python run_liquidity_score.py` | Option liquidity 0–100 |

#### Modules 8–9 + strike inputs

| Order | Command | What it does |
|------|---------|--------------|
| 25 | `python run_entry_trigger.py` | Final CALL/PUT gate → `md:entry:trigger` |
| 26 | `python run_strike_select.py` | ATM / slight-OTM contract → `md:strike:select` |
| 27 | `python run_expected_move.py` | Module 8 expected move → `md:expected_move:signal` |
| 28 | `python run_greeks_change.py` | Module 9 greeks change → `md:greeks_change:signal` |

`run_capital_alloc.py` is also started by `run_all` (legacy sizing). It is **not** archived.

#### Decision layer — Modules 10 / 12 / 11+20 / 22 (shadow, PAPER only)

Runs **alongside** `strike_select` / `capital_alloc`; nothing is sent to the broker. Design and every
default are recorded in [`DECISION.md`](DECISION.md).

| Order | Command | What it does |
|------|---------|--------------|
| 29 | `python run_strike_intel.py` | Strike Intelligence Engine: ranks ATM±5 strikes → top-3 → `md:strike:intel` |
| 30 | `python run_account.py` | Account snapshot (paper ledger, or Angel getRMS when `ACCOUNT_MODE=live`) → `md:account:latest` |
| 31 | `python run_probability.py` | Probability Engine 0–100 + grade + decision → `md:probability` (legacy zset `md:probability:rank`) |
| 31b | `python run_trade_ranking.py` | Module 13 Trade Ranking: 13 weighted scores × direction agreement × reward/risk × data quality, hard gates, ranks all live candidates, one side per underlying / one new trade per sector, `NO_TRADE` allowed → `md:ranking`, `md:ranking:latest:{SYM}:{SIDE}`, `md:ranking:rank`, `md:ranking:cycle`. `RANK_MODE=shadow` (default): ICARE still reads `md:probability` |
| 32 | `python run_icare.py` | ICARE: trade quality, risk class, EV, lots = MIN(margin, risk, capital, portfolio, liquidity) → `md:icare` |
| 32b | `python run_order_executor.py` | Module 14 Order Executor: re-validates each ICARE approval (kill switch, 09:20–15:20, quote ≤ 3 s, spread ≤ 1 %, drift ≤ 2 %, margin, exposure), buys with **limit orders only** (mid → ask + 0.5 % cap, never chased), slices by depth / freeze qty, partial fills continue only if EV beats the extra cost, 10 s timeout → `md:exec`, `md:exec:fill`, `md:exec:latest:{trade_id}`. `EXEC_MODE=shadow` (default) simulates; live is disabled |
| 33 | `python run_trade_journal.py` | Paper-trades ICARE `APPROVED` (entry at ask, exits SL/target/time/15:20 at bid; with `EXEC_MODE=paper` entry = executor's actual fill) → `md:journal`, `md:journal:stats`. PnL is net of charges (`charges.json`), gross kept as `gross_pnl` |
| 34 | `python run_adaptive_tsl.py` | Module 18 Adaptive Trailing SL & Re-entry: dynamic trail % (only tightens), confirmed exits, swing-break re-entry via ICARE → `md:tsl`, `md:tsl:latest:{TSYM}`, `md:tsl:reentry`. `TSL_MODE=shadow` (default) observes only |
| 35 | `python run_circuit_breaker.py` | Module 16 Circuit Breaker: daily/per-trade loss caps, exposure cap, entry/exit mismatch, command watchdog, abnormal behaviour → trips `md:control:kill_switch` (sticky across restarts) → `md:circuit:latest`, `md:circuit:events`. `--status` shows state, `--reset` clears a trip. Emergency exits of open positions only with `CB_EMERGENCY_EXIT=1` |
| 36 | `python run_slippage_estimator.py` | Module 19 Slippage Estimator: for each ICARE approval walks 5 depth levels → VWAP fill, slippage, unfilled qty, round-trip cost → `md:slippage:estimate`, `md:slippage:latest:{TSYM}` (advisory) |
| 37 | `python run_portfolio_exposure.py` | Module 21 Portfolio Exposure Monitor: open positions → premium deployed, unrealized PnL, risk to SL, per underlying / sector / side, ICARE limit breaches → `md:portfolio:exposure` |
| 38 | `python run_addons.py` | Add-ons 1–11 on each 1m candle → `md:addons:signal`, `md:addons:latest:{SYM}`, `md:addons:sector_heatmap`, `md:addons:sector_change` |

Key settings (`.env`, all optional — defaults shown):

```env
SIE_STRIKES_AROUND=5         # needs STRIKES_AROUND >= this
SIE_HOLD_MINUTES=60          # expected holding time (theta risk + projection)
SIE_MIN_LIQUIDITY=70         # strike hard reject; 50 = liquidity module's YELLOW band
PROB_ENFORCE_MIN_SAMPLES=0   # 1 = reject until 30 journal trades exist
ACCOUNT_MODE=paper           # paper | live (live logs in to Angel for getRMS)
TOTAL_CAPITAL=100000
ICARE_MAX_RISK_PER_TRADE=7500   # also capped at ICARE_MAX_RISK_PCT=2 (% of capital)
ICARE_MAX_OPEN_TRADES=5
ICARE_DAILY_LOSS_LIMIT_PCT=2
ICARE_VOL_RISK_BASELINE_PCT=0  # Module 17: >0 shrinks risk when expected move % > baseline (0 = off)
CB_DAILY_LOSS_CAP=25000         # circuit breaker trip; also CB_MAX_LOSS_PER_TRADE, CB_MAX_TOTAL_EXPOSURE
CB_EMERGENCY_EXIT=0             # 1 = on EMERGENCY trip, send exit requests for all open positions
ICARE_MAX_PORTFOLIO_RISK_PCT=5
ICARE_MAX_MARGIN_UTIL_PCT=80
PAPER_TRADING=1              # 0 = journal worker records nothing
TSL_MODE=shadow              # Module 18: shadow = record would-be exits/re-entries only; active = journal
                             # closes on TRAILING_STOP, target stops closing trades, ICARE takes re-entries
                             # (set the same value for run_adaptive_tsl, run_trade_journal and run_icare)
TSL_MAX_REENTRIES=2
TSL_COOLDOWN_MIN=10
TSL_HARD_BREACH_PCT=3        # exit without confirmation this far below the trailing stop
TSL_CONFIRM_MAX_SEC=60       # or after this long below it
TSL_RANGE_STRONG_LOW_VOL=4,6 # trail % ranges (also _STRONG_HIGH_VOL, _MODERATE, _WEAK, _EXPIRY, _GAMMA)
TSL_V2_MODE=shadow           # Module 18 V2: market regime (NEWS_DRIVEN from a VIX jump or a shock bar,
                             # VOLATILE from India VIX, STRONG_TRENDING from breadth + trend), IV LEVEL in
                             # the volatility score, and a market-structure stop (nearest swing / pivot /
                             # Fibonacci level mapped to the premium through delta; tighten-only).
                             # shadow = published as v2_* fields next to the live stop; active = applied
                             # (V1 kept as v1_* fields). Compare ADAPTIVE_TSL vs ADAPTIVE_TSL_V2 in the
                             # Fyers backtest (reports/phase2_exit_policies.md) before switching.
TSL_VIX_VOLATILE=20          # V2: India VIX at/above -> VOLATILE (trail % treated as high volatility)
TSL_VIX_SHOCK_PCT=8          # V2: VIX up this % on the day -> NEWS_DRIVEN (no news feed: shock proxy)
TSL_SHOCK_BAR_ATR=3          # V2: last 1-min bar range >= this x ATR -> NEWS_DRIVEN
TSL_RANGE_NEWS=15,20         # V2: trail % range while NEWS_DRIVEN
TSL_IV_LO=15 / TSL_IV_HI=60  # V2: IV level (%) mapped to volatility 0..100
TSL_STRUCTURE_MIN_ROOM_PCT=3 # V2: a structure level closer than this to the bid is skipped (noise)
                             # Block after 2 failed re-entries also clears on a NEW setup: a fresh entry
                             # on a different pivot level after the block (ICARE removes the block).
EXEC_MODE=shadow             # Module 14: shadow = simulate execution, journal opens at the ask as before;
                             # paper = journal opens from md:exec:fill (actual simulated fill / lots);
                             # live = REAL orders, refused unless EXEC_LIVE_ENABLED=1 + EXEC_STATIC_IP matches
                             # + EXEC_LIVE_MAX_ORDER_VALUE (set the same mode for run_order_executor,
                             # run_trade_journal and run_icare)
EXEC_MAX_SLIPPAGE_PCT=0.5    # price cap = first ask + this %
EXEC_MAX_SPREAD_PCT=1.0      # no entry above this spread
EXEC_TIMEOUT_SEC=10          # cancel what is left after this
EXEC_NO_ENTRY_BEFORE=09:20   # opening window; stock options also stop at EXEC_EXPIRY_CUTOFF=13:00 on expiry day
RANK_MODE=shadow             # Module 13: shadow = ranking publishes only; active = ICARE consumes md:ranking
                             # TAKE_TRADE emissions instead of md:probability (set for run_trade_ranking and run_icare)
TRADING_PROFILE=normal_intraday  # conservative | normal_intraday | aggressive (min probability / score / EV per risk)
RANK_CANDIDATE_TTL_SEC=120   # candidate book expiry
RANK_CYCLE_SEC=5             # re-rank interval
RANK_BATCH_WINDOW_SEC=3      # wait for near-simultaneous candidates before emitting
RANK_MAX_PER_SECTOR=1        # new trades per sector (open positions count)
RANK_W_PROBABILITY=20        # weights RANK_W_<COMPONENT>, must sum to 100
```

Kill switch (blocks every new trade in Trade Ranking; also a toggle in the Streamlit decision tab):
`redis-cli set md:control:kill_switch 1` (off: `set ... 0`).

Pre-flight / review:

```bash
python check_strike_coverage.py      # every ATM±5 contract has greeks + liquidity + bid-ask keys
python learn_weights.py              # offline learning report from the journal (read-only);
                                     # includes "fixed vs adaptive trailing stop" — check it before TSL_MODE=active
```

#### Optional: API

```powershell
python run_api.py
```

- `GET /market-data/1m`
- `GET /market-data/volume`
- `WS /ws/market`
- `GET /scan/step1`
- `GET /scan/step2`

#### Parquet archiver (Redis → `data_lake/`)

One process archives Angel One ticks/greeks/candles **and** every layer through Greeks Change:

```powershell
python run_archiver_layers.py all
```

List streams:

```powershell
python run_archiver_layers.py list
```

Archive one stream only (example):

```powershell
python run_archiver_layers.py greeks_change
```

Do **not** also start `run_archiver_all.py` or `run_archiver_signals_csv.py`. To archive a single stream, pass its name instead (e.g. `python run_archiver_layers.py candles_5m`; `list` shows all names).

---

## Data lake layout

All parquet lands in `angel_md_redis/data_lake/` (same folder as Angel One ticks):

```
data_lake/
  stream=md_ticks_eq/dt=YYYY-MM-DD/symbol=.../part-*.parquet
  stream=md_greeks_snap/dt=YYYY-MM-DD/...
  stream=md_candles_1m/dt=YYYY-MM-DD/symbol=.../part-*.parquet
  stream=md_supertrend_bias/dt=YYYY-MM-DD/symbol=.../part-*.parquet
  stream=md_volume_signal/dt=YYYY-MM-DD/symbol=.../part-*.parquet
  stream=md_expected_move_signal/dt=YYYY-MM-DD/symbol=.../part-*.parquet
  stream=md_greeks_change_signal/dt=YYYY-MM-DD/symbol=.../part-*.parquet
  ...
```

Partitioning is by **calendar date** (`dt=`), not by process restart. Folders appear after workers emit and the archiver flushes (about every 10 seconds).

---

## Step 7 — Verify it’s working

1. Producer logs show login + websocket subscriptions.
2. Redis has streams (example with `redis-cli`):

```powershell
docker exec -it md_redis redis-cli
```

```
XLEN md:ticks:eq
XLEN md:candles:1m
XLEN md:entry:trigger
XLEN md:expected_move:signal
XLEN md:greeks_change:signal
KEYS md:greeks_change:latest:*
```

3. Check process logs under `logs/YYYY-MM-DD/` (`producer.log`, `greeks_change.log`, `arch_layers.log`).
4. Confirm parquet under `data_lake/stream=md_greeks_change_signal/`.

---

## Client Excel snapshot (production)

While Redis is up, dump every layer’s **inputs and outputs** for the symbols in `symbols.txt` into one workbook the client can review:

```bash
cd angel_md_redis
source venv/bin/activate   # if not already
chmod +x export_client_excel.sh
./export_client_excel.sh
```

Or:

```bash
python3 export_client_excel.py
python3 export_client_excel.py --symbols RELIANCE,TCS,INFY
```

File lands in `client_output/OptionRider_LayerAudit_YYYY-MM-DD_HHMM.xlsx` with sheets:

- `00_Cover` — how to verify
- `01_Summary` — key output + OK/EMPTY per symbol
- `02_Layer_IO` — full input/output JSON per layer
- `03_Per_Symbol` — flattened latest fields

Needs `openpyxl` (`pip install -r requirements.txt`). Pipeline can keep running; this is a snapshot, not a worker.

---

## Live dashboard (Streamlit)

Same Redis snapshot as the Excel, as a production UI:

```bash
cd angel_md_redis
source venv/bin/activate
chmod +x run_dashboard.sh
./run_dashboard.sh
```

Open **http://127.0.0.1:8501**

`./run_all.sh` starts the dashboard as well (skip with `START_DASHBOARD=0`). Port: `DASHBOARD_PORT` (default 8501).

**Windows:** `run_all.ps1` also starts it (same `START_DASHBOARD` / `DASHBOARD_PORT` switches), bound to `127.0.0.1`. The market-hours scheduler therefore starts and stops it together with the pipeline.

### Password

Add `DASHBOARD_PASSWORD=<something long>` to `.env` and restart the dashboard. Everyone then has to enter it before seeing anything. Leave it unset for local-only use.

### Share with a few people (Cloudflare Tunnel + Access)

This gives an HTTPS link like `https://dash.yourdomain.com` without opening router ports. Cloudflare checks each visitor's email before the page loads. You need a free Cloudflare account and a domain whose DNS is on Cloudflare.

1. **Create the tunnel.** Cloudflare dashboard → Zero Trust → Networks → Tunnels → *Create a tunnel* → type *Cloudflared* → name it `option-rider`. Choose *Windows* and copy the `cloudflared.exe service install <TOKEN>` command it shows.
2. **Install cloudflared on this PC** (admin PowerShell):
   ```powershell
   winget install --id Cloudflare.cloudflared
   cloudflared.exe service install <TOKEN>
   ```
   This installs a Windows service that starts with the PC.
3. **Public hostname.** In the tunnel → *Public Hostname* → add `dash.yourdomain.com` → service `HTTP` → `localhost:8501`.
4. **Restrict who can open it.** Zero Trust → Access → Applications → *Add* → *Self-hosted* → domain `dash.yourdomain.com`. Add a policy: *Allow* → *Emails* → the addresses of the people who should see it. Visitors get a one-time code by email.
5. Open the link from your phone to check. Outside 09:15–15:30 IST the dashboard is stopped, so the link shows a Cloudflare error page.

Keep `DASHBOARD_PASSWORD` set as a second layer.

### Host on Streamlit Community Cloud

The dashboard runs on share.streamlit.io and reads a small cloud Redis. The pipeline and its full Redis stay on your PC. `run_cloud_mirror.py` copies only what the dashboard reads (latest signals, the last 1000 ticks/candles per stream, and the PC's stream sizes) every 5 seconds, which is about 1 MB.

1. **Cloud Redis.** Create a free database at redis.io/try-free (Redis Cloud, 30 MB). From its *Connect* panel, copy the public endpoint and the default user's password.
2. **Mirror on the PC.** Add this to `angel_md_redis\.env`:
   ```env
   CLOUD_REDIS_URL=redis://default:<password>@<endpoint-host>:<port>
   ```
   `run_all.ps1` / `run_all.sh` then start the `cloud_mirror` worker with the pipeline, and `stop_all` stops it. To try it alone: `python run_cloud_mirror.py`. It logs `[MIRROR] ok ...` once a minute.
3. **Deploy.** share.streamlit.io → *Create app* → *Deploy a public app from GitHub* → repository `airaojagruti611/New-smart-api`, the branch you want, main file `angel_md_redis/streamlit_app.py`. Your GitHub account needs access to the repo, and Streamlit must be allowed to read it.
   - *Advanced settings* → Python **3.11** (matches `requirements.txt`).
   - *Secrets*:
     ```toml
     REDIS_URL = "redis://default:<password>@<endpoint-host>:<port>"
     DASHBOARD_PASSWORD = "<something long>"
     ```
     The app copies these into environment variables at start-up, and Secrets win over `.env`.
4. **Who can open it.** Anyone with the link reaches the password prompt. Streamlit's own *Share* settings can also limit viewers to invited emails.

While the pipeline is stopped, the hosted dashboard shows the last copied data, and the sidebar shows **PC DATA PAUSED** with the time of the last sync. Streamlit puts apps with no visitors to sleep after a while; opening the link wakes them up.

---

## Strike / Capital / Learning tunables (env vars)

All optional; defaults shown. Set in `.env` before `run_all`. Workers: `run_strike_select.py`, `run_capital_alloc.py`, `run_paper_tracker.py`, `run_strike_learning.py`, `run_archiver_outcomes.py` (all started by `run_all.ps1` / `run_all.sh`).

| Variable | Default | Meaning |
|---|---|---|
| `STRIKE_CANDIDATES_AROUND` | 3 (max 10) | Strikes each side of ATM scored (signal side only; no extra WS tokens) |
| `STRIKE_W_LIQUIDITY` / `_EM_FIT` / `_DELTA` / `_THETA` / `_GAMMA` / `_VEGA` | 0.25/0.25/0.20/0.15/0.10/0.05 | Strike score weights |
| `STRIKE_MIN_LIQUIDITY` / `STRIKE_MAX_SPREAD_PCT` / `STRIKE_MAX_AGE_SEC` | 70 / 5 / 120 | Hard filters |
| `STRIKE_MIN_CONFIDENCE` | 70 | Below this => `SKIP reason=below_confidence` |
| `STRIKE_BAND_STRONG_TREND` / `_NORMAL` / `_HIGH_VOL` / `_EXPIRY_DAY` | 0.60,0.75 / 0.45,0.60 / 0.35,0.50 / 0.55,0.70 | Target abs(delta) band per regime |
| `STRIKE_EXPECTED_HOLD_MIN` / `STRIKE_THETA_RISK_MAX` | 30 / 0.10 | Theta cost over hold vs premium |
| `STRIKE_IV_VIEW` | (empty) | `CONTRACT` penalises vega; empty = neutral |
| `STRIKE_HIGH_VOL_EM_PCT` | 2.0 | EM % of spot that classifies HIGH_VOL |
| `STRIKE_EXEC_NO_LIVE` / `STRIKE_MISSING_PENALTY` / `STRIKE_OI_TARGET_BONUS` | 50 / 5 / 5 | Missing-data handling, OI target bonus |
| `STRIKE_USE_LEARNING` / `LEARN_MIN_SAMPLES` / `STRIKE_W_LEARNING` | 0 / 50 / 0.15 | Use historical bucket score (off = record mode) |
| `TOTAL_CAPITAL` / `MAX_RISK_PER_TRADE_PCT` | 100000 / 5 | Capital and max loss per trade |
| `CAPITAL_RESERVE_PCT` / `CAPITAL_U_MAX_PCT` | 20 / 80 | Reserve and max utilisation of deployable capital |
| `CAPITAL_SL_PCT` / `CAPITAL_MAX_POSITION_PCT` / `CAPITAL_LIQ_DEPTH_FRACTION` | 30 / 25 / 0.25 | Lot limits (risk / portfolio / depth) |
| `CAPITAL_HIGH_VOL_FACTOR` / `CAPITAL_POOR_LIQ_FACTOR` / `CAPITAL_POOR_LIQ_BELOW` | 0.7 / 0.7 / 40 | Weight scaling |
| `CAPITAL_BATCH_WINDOW_MS` | 60000 | Signals batched before joint allocation |
| `CHG_BROKERAGE_PER_ORDER` / `CHG_STT_SELL_PCT` / `CHG_EXCH_TXN_PCT` / `CHG_SEBI_PER_CRORE` / `CHG_STAMP_BUY_PCT` / `CHG_GST_PCT` | 20 / 0.15 / 0.03503 / 10 / 0.003 / 18 | Charge model (options) |
| `PAPER_TARGET_PCT` / `PAPER_SL_PCT` / `PAPER_MAX_HOLD_MIN` | 30 / 20 / 60 | Paper-trade exits (target fallback when no delta/EM) |
| `PAPER_NO_TICK_TIMEOUT_SEC` / `PAPER_SESSION_END_HHMM` | 120 / 1520 (IST) | Pending timeout, session end |
| `LEARN_INTERVAL_SEC` / `LEARN_MAX_ROWS` / `LEARN_PRIOR_N` / `LEARN_EXP_SCALE_PCT` | 300 / 50000 / 20 / 20 | Bucket stats recompute |

---

## Spec-completion workers and settings (2026-11-17)

Added to close the `-3.docx` gaps (see `REMAINING_WORK.md`). All are started by `run_all.sh` / `run_all.ps1`,
stopped by `stop_all.*` and checked by `pipeline_health.py`. Run them in **shadow** first where a mode exists.

| Command | What it does → output |
|---|---|
| `python run_exit_engine.py` | Exit Order Module: SL > TSL > Fib 0.236 > spread > flow/OI > Greeks > exhaustion, one `EXIT_POSITION` per position → `md:exit:decision:{trade_id}`, `md:exit:command`, `md:exit`. `EXIT_ENGINE_MODE=shadow` (default) records only; `active` lets the journal close on it |
| `python run_greeks_regime.py` | Greeks phases (Accumulation / Markup / Distribution / Markdown) + Greeks Participation Score → `md:greeks:regime:latest:{SYM}` |
| `python run_vacuum_zone.py` | Low-volume / thin-OI zones for the Expected Move ×0.4 input → `md:vacuum:latest:{SYM}` |
| `python run_correlation.py` | 1-minute return correlation (ICARE fallback when daily history is short) → `md:correlation:matrix:latest` |
| `python run_portfolio_intel.py` | Breadth, volatility regime, APPROVE / REDUCE_SIZE / WAIT / REJECT recommender → `md:portfolio:intel:latest`, `md:vol:regime:latest` |
| `python run_journal_engine.py` | AI Trade Journal: SQLite event log, counterfactual exit replay, exit probabilities, parameter recommendations (never auto-applied). Operator: `--list`, `--paper ID --by NAME`, `--approve ID --by NAME`, `--reject ID --by NAME`, `--report TRADE_ID`, `--export DIR` |
| `python run_derivs_poller.py` | REST poll every 60 s (one request, no WS tokens): near+next-month futures OI build-up → `md:oi:futures:latest:{SYM}`; India VIX (token 99926017) → `md:vix:latest` |

Offline: `python scripts/portfolio_intel_report.py [--publish] [--backfill-vol-history]` (analogues, walk-forward,
calibration, drift). Circuit breaker operator commands: `python run_circuit_breaker.py --status | --kill --who NAME --why TEXT | --reset --who NAME --why TEXT`.

Key settings (defaults shown). **Bold = changes live behaviour by default.**

| Variable | Default | Meaning |
|---|---|---|
| `EXIT_ENGINE_MODE` | shadow | `active` = journal closes on the exit engine's decision |
| **`TSL_CONFIRM_EXIT`** | **0** | TSL hit exits immediately; `1` = old confirmation step |
| `EXIT_FIB_LEVEL` / `EXIT_FIB_MIN_GAIN_PCT` | 0.236 / 5 | Fib exit level; arms once the high is this % above entry |
| `EXIT_EXHAUSTION_SIGNALS` | 3 | Exhaustion signals needed to exit (2 = warning) |
| **`CB_DAILY_LOSS_CAP` / `CB_MAX_LOSS_PER_TRADE`** | **4500 / 1500** | Circuit breaker caps (net of charges) |
| **`CB_MAX_ENTRIES_PER_DAY` / `CB_MAX_CONSECUTIVE_LOSSES`** | **5 / 3** | Entry count / loss-streak halt |
| **`CB_MAX_ORDER_LOTS` / `CB_MAX_ORDER_VALUE` / `CB_MAX_ORDER_QTY`** | **10 / 100000 / 0** | Per-order caps; the executor clips each slice to these before placing (0 = off) |
| `CB_PNL_BASIS` / `CB_CRITICAL_FAULT_RESPONSE` | total / exit | `realized` only; `alert` instead of exit on critical faults |
| `CB_EMERGENCY_EXIT` | 0 | Real breaker-triggered exits (else logged as shadow) |
| `CB_FEED_STREAMS` / `CB_EXIT_ENGINE_PREFIX` | (set) | Set to empty to disable the stale-feed / missing-TSL-state checks |
| `CB_OPERATORS` / `CB_RESET_PIN` | (empty) | Who may reset; dashboard PIN (never stored in Redis) |
| **`RISK_VOL_REGIME_SIZING`** | **1** | Spec volatility table LOW 0.8 / NORMAL 1.0 / HIGH 0.7 / EXTREME block, plus expiry/theta factor |
| `RISK_VOL_REGIME_KEY` | md:vol:regime:latest | Market volatility regime source |
| `RISK_CORRELATION_ENABLED` / `RISK_CORR_INTRADAY` | 1 / 1 | Correlated-exposure cap (daily → intraday → sector 0.6 floor) |
| `EXEC_FUNDS_MAX_AGE_SEC` | account max age | Live: block orders when the funds snapshot is older |
| **`PI_GATE_MODE`** | **enforce** | Portfolio Intelligence at entry (ICARE): REJECT/WAIT block, REDUCE_SIZE cuts lots. Use `shadow` while rolling out — if `run_portfolio_exposure` or `run_account` is down, WAIT holds all entries |
| `PI_GATE_ON_STALE` / `PI_GATE_MAX_AGE_SEC` / `PI_GATE_REDUCE_FACTOR` | pass / 120 / 0.75 | Stale intel docs pass (flagged) or `block` |
| `PI_UNIVERSE` | (symbols.txt) | `fo` = whole F&O list (will show LOW_COVERAGE) |
| **`TRADE_STRUCT_MODE`** | **enforce** | Reject confidence < 60, EM < 0.5 %, delta > 0.85, IV > `TRADE_STRUCT_MAX_IV` (75); stale EM rejects |
| **`ENTRY_BREADTH_GATE`** | **oppose** | Block CE in bearish / PE in bullish breadth; `strict` / `off` |
| `RANK_VETO_WEAK_HIGH_VOL` | 1 | Trade Ranking NO_TRADE on weak trend + high volatility |
| `JE_DB_PATH` / `JE_POLICIES` / `JE_PROFIT_LOCK_ENABLED` | data_lake/journal/trade_journal.sqlite3 / A_SL10_TSL8…;B_SL10_TSL12… / 0 | Journal DB, replay policies, profit-lock (replay only) |
| `SLIPPAGE_EXIT_URGENT_LEVELS` | (empty) | Also bucket `urgency=HIGH` exits separately in slippage calibration |
| `DERIVS_POLL_SEC` / `DERIVS_WINDOW_SEC` | 60 / 300 | Futures/VIX poll cadence and build-up window |
| `DERIVS_OI_CHG_PCT_MIN` / `DERIVS_PRICE_CHG_PCT_MIN` | 0.5 / 0.05 | Build-up thresholds (tune on live data) |

---

## Momentum shortlist (pre-trade stock + option selection)

`run_momentum_scan.py` (`app/momentum_scan.py`) replaces the old "has it already moved?"
scan (`scan_step1_step2.py`: day high/low ±2%, option high/open +30%) with "is it
**still** moving, and is the option following?". Every 30 s from 09:16 IST it scores
every stock in `symbols.txt` and publishes the top N to `md:momentum:shortlist`
(also `GET /scan/momentum`, per stock `md:momentum:scan:latest:{SYM}`).

**Only today's, non-expired data:** ticks are read from 09:00 IST today (stream ids are
timestamps), option ticks need `expiry >= today` and `= md:active_expiry[underlying]`,
and stocks must be in `md:universe:fo` and not in `md:fo:ban` — the same rules as
the ScripMaster / F&O-universe refresh. `scan_step1_step2.py` and `/scan/step1|step2`
now apply the today-only and expiry filters too.

| Check | Pass rule (eligible) | Score |
|---|---|---|
| Move vs prev close | \|chg %\| ≥ `MOMENTUM_MIN_MOVE_PCT` (1.0) | 20 (full at `MOMENTUM_FULL_MOVE_PCT` 3%) |
| Holding the extreme | range position in trade direction ≥ `MOMENTUM_MIN_RANGE_POS` (0.6) | 20 |
| 5 / 15-min ROC in direction | — | 10 + 10 (full at 0.5% / 1.0%) |
| Relative volume (addons) | — | 10 (2× same-time average = full) |
| Supertrend + EMA agree (`md:momentum:confirm`) | — | 10 |
| ATM option on trade side expanding, opposite side falling | premium up vs prev close | 10 (both sides up = IV, flagged, 0) |
| Option near its day high | ltp/high ≥ `MOMENTUM_MIN_OPT_NEAR_HIGH` (0.80) | 10 |
| Option spread | ≤ `MOMENTUM_MAX_SPREAD_PCT` (5%) | — |

Missing optional inputs (ROC history, relative volume, trend) score 0 — never optimistic.

**ICARE gate — `MOMENTUM_GATE_MODE`** (`run_icare.py`):

| Mode | Effect |
|---|---|
| `off` | ignored |
| `shadow` (default) | never rejects; flags `momentum_shadow:<reason>` on the ICARE payload/log so you can see what *would* be blocked |
| `enforce` | rejects fresh entries: `momentum_not_shortlisted`, `momentum_side_mismatch` (shortlisted for CE, signal is PE or vice-versa), `momentum_shortlist_unavailable` / `momentum_shortlist_stale` (worker down, older than `MOMENTUM_GATE_MAX_AGE_SEC` 180 s, or another day — fail closed). Module 18 re-entries are exempt |

Other settings: `MOMENTUM_TOP_N` (12), `MOMENTUM_SCAN_INTERVAL_SEC` (30), `MOMENTUM_START` /
`MOMENTUM_END` (09:16 / 15:30), `MOMENTUM_MAX_TICK_AGE_SEC` (120), `MOMENTUM_MIN_SCORE` (0).
Check by hand: `python run_momentum_scan.py --once --dry-run` prints today's shortlist and writes nothing.

---

## Slippage gate in the Order Executor (spec Module 18 §5–§6)

The Slippage Estimator's decision is now applied by the executor itself, on the exact quote it
is about to trade (`app/order_executor/slippage_gate.py`). `run_slippage_estimator.py` still
publishes estimates and does the fill join + recalibration; the gate reads its calibration
buckets (`md:slippage:calib:*`).

| `EXEC_SLIPPAGE_GATE_MODE` | Effect |
|---|---|
| `off` | not evaluated |
| `shadow` (default) | evaluated; verdict on the `VALIDATED` event and the final report (`slippage_gate`); execution unchanged |
| `enforce` | `REJECT` → `REJECTED_BEFORE_EXECUTION` with `SLIPPAGE_COSTS_EXCEED_EDGE` / `SLIPPAGE_SLIPPAGE_ABOVE_LIMIT` / `SLIPPAGE_INSUFFICIENT_EXECUTION_DATA`; no lot fits inside the limit → waits (`SLIPPAGE_WAIT`, `WAIT_LIQUIDITY` event) until the command TTL; `REDUCE_QUANTITY` / `REDUCE_OR_WAIT` → lots capped (`REDUCED_SLIPPAGE`, limiting `slippage`); price cap = min(`EXEC_MAX_SLIPPAGE_PCT` cap, best ask + S_max on the tick grid), never below the ask |

S_max = min(policy `SLIPPAGE_MAX_PCT` / `SLIPPAGE_MAX_ABS`, trade economics `SLIPPAGE_ECON_SHARE` × edge,
liquidity `SLIPPAGE_LIQ_SPREAD_MULT` × spread). The recommended limit price is rounded to the
contract tick (BUY down, SELL up — never past the limit). Check `slippage_gate` on the reports in
shadow mode before switching to `enforce`.

---

## ICARE capital budget (spec §18.3 / §18.4 / §18.9)

| Setting | Default | Effect |
|---|---|---|
| `ICARE_DEPLOY_MODE` | `shadow` | Deployable budget: reserve = total capital × `CAPITAL_RESERVE_PCT` (20); budget = min(available − pending − reserve, available × `CAPITAL_U_MAX_PCT` (80)). `enforce` adds the lot limit `deploy_budget` (and so caps post-trade utilisation); `shadow` reports `lots_by_deploy_budget` + flag `DEPLOY_BUDGET_SHADOW` when it would cut |
| `ICARE_SCORE_ALLOC_MODE` | `shadow` | Score-weighted share: A_i = run_capital_alloc's weight W_i × ICARE's budget above. Only the weight is used — lots and risk use **ICARE's own stop**, never the engine's fixed `CAPITAL_SL_PCT`. `enforce` adds the lot limit `score_allocation` and rejects `score_alloc_unavailable` / `score_alloc_side_mismatch`; `shadow` flags `SCORE_ALLOC_SHADOW*` |
| `ICARE_SCORE_ALLOC_MAX_AGE_SEC` | 300 | Older `md:capital:alloc:latest:{SYM}` = unavailable |
| (always on) | — | `EXEC_MODE=live` with a missing / stale / errored / paper-fallback account snapshot → `account_stale` (flag `ACCOUNT_UNVERIFIED`): no approval on made-up capital |

The same `CAPITAL_RESERVE_PCT` / `CAPITAL_U_MAX_PCT` are read by `run_capital_alloc.py`, so both
engines agree. Reports carry `reserve_capital`, `deploy_budget`, `lots_by_deploy_budget`,
`score_alloc_capital`, `lots_by_score_alloc`.

---

## Pipeline order (dependency map)

```
producer ──► greeks ──► joiner ──► greeks_analyzer
    │
    └──► candles_publisher ──► candles_resampler
                │
                ├──► daily_pivots ──► level_entry ──┐
                ├──► htf_trend_filter ──────────────┤
                ├──► supertrend_mtf_bias ───────────┤
                ├──► ema_cross ──► momentum_confirm ┤
                └──► volume_analyzer / regime ───────┤
                                                   ▼
                                            entry_trigger
                                                   │
                                                   ▼
                                            strike_select
                                                   │
                         expected_move (8) ───────┤
                                                   ▼
                                            greeks_change (9)
                                                   │
                                                   ▼
                                            data_lake/*.parquet

entry_trigger ──► strike_intel (10) ──► probability (12) ──► trade_ranking (13) ──► icare (11+20) ──► trade_journal (22, paper)
                                                                                    ▲   ▲                 │  ▲
                                                                         account ───┘   │ md:tsl:reentry  ▼  │ TRAILING_STOP (active)
                                                                                        └──────── adaptive_tsl (18)
                                                                                        md:journal:stats feeds 12 + 11
(RANK_MODE=shadow: icare keeps reading md:probability; trade_ranking only publishes)
icare (11+20) ──► order_executor (14) ──► md:exec:fill ──► trade_journal   (EXEC_MODE=paper|live;
                                                                          shadow: journal still reads md:icare)
```

Bid-ask / OI / liquidity workers also run in parallel off ticks and feed Modules 7–9.

Start **producer first**; signal workers need candles/ticks flowing (market hours).

---

## Auto-run during market hours (Windows)

`market_scheduler.ps1` keeps the pipeline up **Mon–Fri 09:15–15:30 IST** and stops it outside that window. It checks every 30s, so switching the PC on mid-session starts the pipeline too.

```powershell
.\install_scheduler.ps1              # register "OptionRider Market Scheduler" task
.\install_scheduler.ps1 -Uninstall   # remove it and stop the pipeline
```

- The task runs at user logon and daily at 09:05 IST, waking the PC from sleep. It doesn't run while you're signed out or the PC is off.
- Starts Docker Desktop if needed. Gives up for the day after 3 failed starts.
- Optional `market_holidays.txt` (one `yyyy-MM-dd` per line): those days are skipped.
- Log: `logs\scheduler.log`

---

## Stop services

- Windows launcher: `.\stop_all.ps1` (`-Check` to list running workers)
- Linux launcher: `./stop_all.sh` (`--check` to list running workers)
- Manual: `Ctrl+C` in each terminal
- Redis: `docker compose down`

---

## Freshness & safety settings (QA fixes, 2026-10-05)

Every consumer group starts at id `0`, so a worker replays stream history on
first start. Decision-path workers judge age from the **source** (Redis stream
id time, `bar_ts_ms`, `signal_ts_ms`, quote tick time) and ACK + skip anything
older than these limits:

| Env var | Default | Where |
|---|---|---|
| `LEVEL_MAX_BAR_AGE_SEC` | 120 | level_entry: older bars only warm up state, never signal |
| `ENTRY_MAX_SIGNAL_AGE_SEC` | 120 | entry_trigger / momentum_confirm |
| `STRIKE_INTEL_MAX_SIGNAL_AGE_SEC` | 120 | strike_intel (also starts the chain clock `signal_ts_ms` at the break bar) |
| `PROB_MAX_SIGNAL_AGE_SEC` / `RANK_MAX_SIGNAL_AGE_SEC` / `ICARE_MAX_SIGNAL_AGE_SEC` | 60 | probability / ranking / ICARE |
| `RANK_CANDIDATE_TTL_SEC` | 60 | ranking book, measured from signal time |
| `EXEC_COMMAND_TTL_SEC` | 5 | executor: age of the md:icare message |
| `EXEC_MAX_SIGNAL_AGE_SEC` | 60 | executor: age of the chain origin (`signal_ts_ms`) |
| `EXEC_EXIT_QUOTE_MAX_AGE_SEC` | 30 | live/paper exits: after this, price off the last known bid (an SL exit never stalls) |
| `JOURNAL_MAX_FILL_AGE_SEC` / `JOURNAL_MAX_QUOTE_AGE_SEC` | 120 / 30 | journal (shadow mode only; real fills are always booked) |
| `GREEKS_MAX_AGE_SEC` | 180 | joiner (older broker greeks → local Black-Scholes) |
| `COMPOSITE_OVERRIDE_MAX_AGE_SEC` | 60 | composite FORCE_EXIT (held contracts only) |
| `OI_BOOK_MAX_AGE_SEC` | 22500 | OI book keeps the whole session |
| `EQ_TICK_HEARTBEAT_SEC` | 5 | producer re-emits an unchanged equity book |

Other behaviour changes:

- **Shadow mode never writes `md:exec:fill`**; every fill carries `exec_mode` and the
  journal opens positions only from fills of its own mode.
- **Live exits:** the journal publishes `md:exec:exit_request`; the executor works a
  SELL LIMIT ladder (never market) and confirms via `md:exec:exit_fill`. A live position
  stays in `md:position:open:*` with `exit_pending` until the sell is confirmed.
  `EXEC_EXIT_ENABLED=1` (default) is required by the live gate.
- In paper/live the journal **never discards a real fill**: a fill that breaks a rule (≤ SL,
  after the EOD cut-off, stale) is opened with `opened_forced` and exited immediately.
- Quote age is measured from `recv_ts_ms` (local receive time) on `md:bidask:latest:*`.
- ICARE `expected_value` is now **net of round-trip charges** (`gross_ev`, `charges` also published).
- Daily pivots reject degenerate / after-close / out-of-date daily bars and keep the existing levels.

**After deploying these fixes:** candles already in Redis use the old timestamps
(Angel history stamped at bar start, epoch-aligned 10m/30m). Before the next session
clear the candle/pivot streams (or `FLUSHDB` on a dev box) and re-run
`python run_history_bootstrap.py`.

---

## Common issues

| Problem | Fix |
|--------|-----|
| Missing Angel env vars | Fill all four keys in `.env` |
| `symbols.txt not found` | Run from `angel_md_redis` folder |
| Redis connection refused | `docker compose up -d` |
| Empty signals | Wait for market hours / enough candle history |
| No `data_lake` parquet | Confirm `arch_layers` is running; wait for a flush; do not run old archivers in parallel |
| Empty `md:greeks_change:signal` | Needs `run_expected_move.py` plus an ATM/strikeflow (or strike_select OK) candidate. Restart `run_greeks_change.py` so it joins group `greeks-change-em`. |
| `AG8004 Invalid API Key` on optionGreek | Leave `X_CLIENT_LOCAL_IP` blank (not `127.0.0.1`). Confirm the public IP is allowlisted on the Angel app. |
| Option ticks stop after a websocket reconnect | Fixed: the producer resubscribes options on reconnect, reconnects if no tick arrives for `WS_STALE_SEC` (default 90s) in market hours, and logs in again if the socket closes for good. |
| Duplicate / missing archive files | Stop old `arch_eq` / candle / CSV processes, then restart with `run_all` |

## Backtesting (paper forward test and day replay)

See [`backtest/README.md`](backtest/README.md). In short:

- **Paper forward test**: start with `./backtest/start_paper_forward.sh` instead of `run_all.sh` (paper mode, every gate in shadow). Each evening run `python backtest/daily_report.py --day YYYY-MM-DD`. For a period, use `--day FROM..TO`.
- **Replay a recorded day**: `./backtest/run_replay.sh YYYY-MM-DD`. It runs the whole pipeline against a separate Redis on port 6390, with a faked clock. It needs `sudo apt install faketime` and Docker.
- `run_fo_universe.py` now saves a dated copy of the ScripMaster each day to `data_lake/scripmaster/` (`SCRIPMASTER_ARCHIVE_DIR`), so later replays use that day's exact contracts. `SCRIPMASTER_PATH` and `SCRIPMASTER_NO_REFRESH=1` point the app at a fixed file.
