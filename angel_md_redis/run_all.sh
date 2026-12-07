#!/usr/bin/env bash
set -euo pipefail

BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$BASE"

# venv
source "$BASE/venv/bin/activate"

# timezone for dt=YYYY-MM-DD folders (optional)
export ARCHIVE_TZ="Asia/Kolkata"

# better logs
export PYTHONUNBUFFERED=1
export PYTHONIOENCODING="${PYTHONIOENCODING:-utf-8}"
export PYTHONUTF8="${PYTHONUTF8:-1}"
# DEBUG = every skip/input/output; INFO = decisions + emits (default)
export LOG_LEVEL="${LOG_LEVEL:-DEBUG}"
# FileHandler off: nohup already appends stdout to logs/<date>/<name>.log
export LOG_TO_FILE="${LOG_TO_FILE:-0}"
export LOG_DIR="${LOG_DIR:-$BASE/logs}"

# Refuse to start a second copy: pid files would be overwritten and the first
# set of workers (incl. the order executor) would keep running unstoppable.
# The lock covers the startup window before any pid file exists (bootstrap
# takes minutes); workers inherit fd 9, so it is held while any of them runs.
mkdir -p "$LOG_DIR"
exec 9>"$LOG_DIR/.run_all.lock"
if [[ "${ALLOW_DUPLICATE_START:-0}" != "1" ]] && ! flock -n 9; then
  echo "Another run_all.sh is starting or its workers are still running. Stop it first: ./stop_all.sh"
  exit 1
fi
if [[ "${ALLOW_DUPLICATE_START:-0}" != "1" ]] && ! LOG_DIR="$LOG_DIR" "$BASE/stop_all.sh" --check; then
  echo "Pipeline already running (see above). Stop it first: ./stop_all.sh"
  echo "(or set ALLOW_DUPLICATE_START=1 to start anyway)"
  exit 1
fi

# start redis
docker compose up -d

# Never start workers against a Redis that is not answering on REDIS_URL
# (a wrong port/password makes every worker fail and trips the circuit breaker).
echo "Waiting for Redis on REDIS_URL ..."
if ! python3 - <<'PY'
import sys, time, redis
from app.config import REDIS_URL
deadline, err = time.time() + 30, None
while time.time() < deadline:
    try:
        if redis.Redis.from_url(REDIS_URL, socket_connect_timeout=2).ping():
            print("Redis OK"); sys.exit(0)
    except Exception as e:
        err = e
    time.sleep(1)
print(f"Redis not reachable on REDIS_URL after 30s: {err!r}"); sys.exit(1)
PY
then
  echo "ABORT: Redis is not reachable — check REDIS_URL in .env and 'docker compose ps'. No workers started."
  exit 1
fi
# Some workers read os.getenv("REDIS_URL") without loading .env: export the
# resolved URL (with its password) so every worker connects the same way.
REDIS_URL="$(python3 -c 'from app.config import REDIS_URL; print(REDIS_URL)')"
export REDIS_URL

DAY="$(date +%F)"
LOGDIR="$LOG_DIR/$DAY"
PIDDIR="$LOGDIR/pids"
mkdir -p "$PIDDIR"

start() {
  local name="$1"; shift
  echo "Starting $name ..."
  nohup "$@" >> "$LOGDIR/$name.log" 2>&1 &
  echo $! > "$PIDDIR/$name.pid"
}

echo "Refreshing F&O universe (ScripMaster + NSE ban list, prunes expired symbols.txt entries)..."
python3 run_fo_universe.py >> "$LOGDIR/fo_universe.log" 2>&1 || echo "WARNING: F&O universe refresh failed; see $LOGDIR/fo_universe.log"

echo "Seeding candle history for Indicator Signals..."
python3 run_history_bootstrap.py >> "$LOGDIR/history_bootstrap.log" 2>&1 || echo "WARNING: history bootstrap failed; see $LOGDIR/history_bootstrap.log"
echo "Waiting 8s so the next Angel login uses a fresh TOTP..."
sleep 8

# 1) Producer: WS -> Redis (eq + opt ticks)
start "producer" python3 run_producer.py

# Angel rate-limits concurrent generateSession (same TOTP).
# Greeks waits on md:active_expiry anyway — delay is safe.
echo "Waiting 8s for producer login before greeks..."
sleep 8

# 2) Greeks: REST -> Redis (needs md:active_expiry from producer)
start "greeks" python3 run_greeks_only.py

# 2b) Derivs poller: futures OI build-up + India VIX over REST getMarketData (not WS)
start "derivs" python3 run_derivs_poller.py

# 3) Joiner: opt ticks + latest greeks -> features stream
start "joiner" python3 run_joiner.py

# 3a2) Greeks phase engine: Accumulation/Markup/Distribution per contract
start "greeks_phase" python3 run_greeks_analyzer.py

# 3b) Candles: ticks -> 1m/1d, then resample -> 5m/10m/30m
start "candles_pub" python3 run_candles_publisher.py
start "candles_rs"  python3 run_candles_resampler.py

# 3b2) Daily pivots: prev-day H/L/C -> md:pivots:prevday:{SYMBOL}
start "pivots" python3 run_daily_pivots.py

# 3b2b) HTF trend: Chartink D/W/M close > prev -> CALL/PUT/NEUTRAL
start "htf_trend" python3 run_htf_trend_filter.py

# 3b3) Level entry: 1m close breaks P/R1/R2 or S1/S2 -> BUY CALL / BUY PUT
start "level_entry" python3 run_level_entry.py

# 3c) Supertrend bias: multi-timeframe trend filter (CALL/PUT/NEUTRAL)
start "st_bias" python3 run_supertrend_mtf_bias.py

# 3d) EMA cross: momentum confirmation (EMA9/EMA26)
start "ema_cross" python3 run_ema_cross.py

# 3e) Momentum confirm: Supertrend AND EMA9/26 -> BUY CALL / BUY PUT
start "momentum" python3 run_momentum_confirm.py

# 3e1) Momentum shortlist: stocks still moving + option following (today's non-expired
#      contracts only) -> md:momentum:shortlist; ICARE gate via MOMENTUM_GATE_MODE (default shadow)
start "momentum_scan" python3 run_momentum_scan.py

# 3e2) Volume analyzer: 1m buyer/seller dominance -> Bullish/Bearish Volume
start "volume" python3 run_volume_analyzer.py

# 3e3) Market regime: advance/decline breadth -> CALL/PUT capital bias
start "regime" python3 run_market_regime.py

# 3e2b) Bid-ask intelligence: spread/liquidity signals (eq + opt)
start "bidask" python3 run_bidask_analyzer.py

# 3e2c) Smart money detection: wall/absorption/sweep/cluster signals (eq + opt)
start "smartmoney" python3 run_smart_money.py

# 3e2d) Order flow: direction + support/resistance from bid-ask (eq + opt)
start "orderflow" python3 run_order_flow.py

# 3e2e) Strike flow: order-flow-driven strike selection (synthesizes bidask+smartmoney+orderflow)
start "strikeflow" python3 run_strike_flow.py

# 3e2f) Stock entry/exit: bid-ask-driven entry/exit trigger (stock only)
start "stockflow" python3 run_stock_entry_exit.py

# 3e2g) Option liquidity exit: spread/liquidity withdrawal protection (opt only)
start "optexit" python3 run_option_liquidity_exit.py

# 3e2h) Bid-ask quantity imbalance: raw/weighted/persistent imbalance signal (eq + opt)
start "imbalance" python3 run_bidask_imbalance.py

# 3e2i) Composite score: synthesizes imbalance+orderflow+smartmoney+bidask+strikeflow+optexit
start "composite" python3 run_composite.py

# 3e2i2) Liquidity score: entry sizing + scale-out levels per contract
start "liquidity_score" python3 run_liquidity_score.py

# 3e2j) OI analysis: per-contract long/short buildup classification (Steps 1-4 only, see notes)
start "oi_analysis" python3 run_oi_analysis.py

# 3f) Final entry: HTF + ST + EMA + Volume + Pivot/R1/S1 break -> BUY CALL / BUY PUT
start "entry_trigger" python3 run_entry_trigger.py



# 3g) Strike select: entry signal -> ATM / slight-OTM option contract
start "strike_select" python3 run_strike_select.py

# 3g2) Strike Intelligence Engine (Module 10, shadow alongside strike_select): top-3 ranked strikes
start "strike_intel" python3 run_strike_intel.py

# 3g3) Decision layer (shadow, PAPER only — no broker orders):
#      account snapshot -> Probability Engine -> Trade Ranking -> ICARE lots/risk -> paper-trade journal
start "account" python3 run_account.py
start "probability" python3 run_probability.py
# Module 13 Trade Ranking (RANK_MODE=shadow by default: ICARE keeps reading md:probability)
start "trade_ranking" python3 run_trade_ranking.py
start "icare" python3 run_icare.py
# Module 14 Order Executor (EXEC_MODE=shadow by default: simulated fills, journal unchanged;
# live is refused without EXEC_LIVE_ENABLED=1 + a registered static IP — DECISION.md §7)
start "order_executor" python3 run_order_executor.py
start "trade_journal" python3 run_trade_journal.py
# Module 20 AI Trade Journal Engine (observes only: SQLite journal, replay, recommendations)
start "journal_engine" python3 run_journal_engine.py
# Module 18 Adaptive Trailing SL & Re-entry (TSL_MODE=shadow by default: observes only)
start "adaptive_tsl" python3 run_adaptive_tsl.py
# Exit Order Module (spec 16; EXIT_ENGINE_MODE=shadow by default: decides + records only)
start "exit_engine" python3 run_exit_engine.py
# Breaker alerts (md:alerts) -> desktop / Telegram; started first so it sees the breaker's startup alert
start "alert_notify" python3 run_alert_notify.py
sleep 1
# Module 16 Circuit Breaker (trips md:control:kill_switch; emergency exits only with CB_EMERGENCY_EXIT=1)
start "circuit_breaker" python3 run_circuit_breaker.py
# Module 19 Slippage Estimator (advisory) + Module 21 Portfolio Exposure Monitor
start "slippage" python3 run_slippage_estimator.py
start "exposure" python3 run_portfolio_exposure.py
# Portfolio Intelligence: breadth + volatility regime (md:vol:regime:latest) + APPROVE/REDUCE_SIZE/WAIT/REJECT
start "portfolio_intel" python3 run_portfolio_intel.py

# 3h) Capital alloc: regime bias + strike -> sized CALL/PUT notional
start "capital_alloc" python3 run_capital_alloc.py

# 3h2) Adaptive learning (record mode): paper trades -> md:journal:outcome -> bucket stats
start "paper_tracker" python3 run_paper_tracker.py
start "strike_learning" python3 run_strike_learning.py
start "arch_outcomes" python3 run_archiver_outcomes.py

# 3h3) Add-ons 1-11 (scanners on 1m candles)
start "addons" python3 run_addons.py

# 3i) Expected move (Module 8) + Greeks change (Module 9)
start "expected_move" python3 run_expected_move.py
start "greeks_change" python3 run_greeks_change.py
# 3i2) Greeks regime (4-phase matrix + participation), vacuum zones (EM x0.4 input), ICARE correlation input
start "greeks_regime" python3 run_greeks_regime.py
start "vacuum_zone" python3 run_vacuum_zone.py
start "correlation" python3 run_correlation.py

# 4) One parquet archiver: Angel One + all layer streams -> data_lake/stream=.../dt=YYYY-MM-DD/...
start "arch_layers" python3 run_archiver_layers.py all

# 4b) Copy dashboard inputs to a cloud Redis (Streamlit Community Cloud) when configured
if [[ -n "${CLOUD_REDIS_URL:-}" ]] || grep -qE '^\s*CLOUD_REDIS_URL\s*=\s*\S' .env 2>/dev/null; then
  start "cloud_mirror" python3 run_cloud_mirror.py
fi

# 5) Live Streamlit UI (http://127.0.0.1:8501) — set START_DASHBOARD=0 to skip
if [[ "${START_DASHBOARD:-1}" != "0" ]]; then
  start "dashboard" streamlit run streamlit_app.py \
    --server.port "${DASHBOARD_PORT:-8501}" \
    --server.address "${DASHBOARD_ADDR:-0.0.0.0}" \
    --server.headless true \
    --browser.gatherUsageStats false
fi

echo
echo "All started."
echo "Logs: $LOGDIR"
echo "PIDs: $PIDDIR"
echo "Dashboard: http://127.0.0.1:${DASHBOARD_PORT:-8501}"
echo "To stop everything (SIGTERM, then SIGKILL after \${STOP_TIMEOUT:-20}s; works after midnight too):"
echo "  ./stop_all.sh"
echo "Client Excel (any time while Redis is up):"
echo "  ./export_client_excel.sh"
echo "  python3 export_client_excel.py --symbols RELIANCE,TCS,INFY"