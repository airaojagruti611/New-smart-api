#!/usr/bin/env bash
# Option 2 — replay one recorded trading day through the whole pipeline (paper mode).
#
#   ./run_replay.sh 2026-09-21                     full day, report at the end
#   ./run_replay.sh 2026-09-21 --to 11:30          stop feeding at 11:30 IST
#   ./run_replay.sh 2026-09-21 --keep-redis        leave the replay Redis up for inspection
#
# How: a separate Redis (Docker, port REPLAY_REDIS_PORT=6390) and every worker run under
# libfaketime with the clock set to <day> 08:55 IST, moving at real speed. replay_market.py
# seeds candle history + the day's ScripMaster, then re-sends the recorded ticks when the faked
# clock reaches them. A full day takes a real ~6.5 h. The live pipeline (6379) is never touched.
#
# Needs: sudo apt install faketime   ·   docker   ·   angel_md_redis/venv (or PYTHON=...)
# Settings for the run: backtest/replay.env (gate modes, capital, ...).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
APP="$ROOT/angel_md_redis"

usage() { sed -n '2,13p' "$0"; exit 2; }
[[ $# -ge 1 ]] || usage
DAY="$1"; shift
[[ "$DAY" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || usage
TO="15:35"; HISTORY_DAYS=5; KEEP_REDIS=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --to) TO="$2"; shift 2 ;;
    --history-days) HISTORY_DAYS="$2"; shift 2 ;;
    --keep-redis) KEEP_REDIS=1; shift ;;
    *) usage ;;
  esac
done

PORT="${REPLAY_REDIS_PORT:-6390}"
URL="redis://localhost:${PORT}/0"
PY="${PYTHON:-$APP/venv/bin/python}"
CLOCK_START="${REPLAY_CLOCK_START:-08:55}"
SETTLE_SEC="${REPLAY_SETTLE_SEC:-300}"
IMAGE="optionrider-redis-faketime"
CONTAINER="optionrider_replay_redis"
LIBFT="${LIBFAKETIME:-/usr/lib/x86_64-linux-gnu/faketime/libfaketime.so.1}"
# Live-only sources: replaced by recorded data (or absent). Archivers would write the
# replay into the REAL data lake. The dashboard / cloud mirror are not needed.
SKIP=" producer greeks derivs arch_layers arch_outcomes cloud_mirror dashboard "

# ── checks ──
[[ "$PORT" != "6379" ]] || { echo "REPLAY_REDIS_PORT must not be 6379 (live Redis)"; exit 1; }
[[ -f "$LIBFT" ]] || { echo "libfaketime not found at $LIBFT — install it: sudo apt install faketime"; exit 1; }
command -v docker >/dev/null || { echo "docker is required for the replay Redis"; exit 1; }
[[ -x "$PY" ]] || { echo "Python not found at $PY (set PYTHON=/path/to/python)"; exit 1; }
[[ -d "$APP/data_lake/stream=md_ticks_eq/dt=$DAY" ]] || {
  echo "No recorded ticks for $DAY in $APP/data_lake/stream=md_ticks_eq/"; ls "$APP/data_lake/stream=md_ticks_eq/" 2>/dev/null | tail -5; exit 1; }
if docker ps -a --format '{{.Names}}' | grep -qx "$CONTAINER"; then
  echo "A replay is already running (container $CONTAINER). Stop it: docker stop $CONTAINER"; exit 1
fi

RUN_DIR="$HERE/runs/${DAY}_$(date +%Y%m%d-%H%M%S)"
mkdir -p "$RUN_DIR/logs"
PIDS=()

# ── fake clock: <DAY> CLOCK_START IST, moving at real speed (one offset for every process) ──
FAKE_START=$(TZ=Asia/Kolkata date -d "$DAY $CLOCK_START" +%s)
OFFSET=$(( $(date +%s) - FAKE_START ))
export FAKETIME="-${OFFSET}s" FAKETIME_DONT_FAKE_MONOTONIC=1
fk() { LD_PRELOAD="$LIBFT" "$@"; }

cleanup() {
  set +e
  if [[ ${#PIDS[@]} -gt 0 ]]; then
    echo "Stopping ${#PIDS[@]} workers ..."
    kill "${PIDS[@]}" 2>/dev/null
    for _ in $(seq 1 20); do
      alive=0; for p in "${PIDS[@]}"; do kill -0 "$p" 2>/dev/null && alive=1; done
      [[ $alive -eq 0 ]] && break; sleep 1
    done
    kill -9 "${PIDS[@]}" 2>/dev/null
  fi
  if [[ $KEEP_REDIS -eq 0 ]]; then docker stop "$CONTAINER" >/dev/null 2>&1; fi
  echo "Run folder: $RUN_DIR"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# ── replay Redis with the same fake clock ──
if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
  echo "Building $IMAGE (once) ..."
  docker build -q -t "$IMAGE" -f "$HERE/docker/Dockerfile.redis-faketime" "$HERE/docker"
fi
docker run -d --rm --name "$CONTAINER" -p "127.0.0.1:${PORT}:6379" -e FAKETIME="$FAKETIME" \
  "$IMAGE" redis-server --save "" --appendonly no >/dev/null
for _ in $(seq 1 30); do "$PY" -c "import redis; redis.from_url('$URL').ping()" 2>/dev/null && break; sleep 1; done

# ── environment of every replay process (replay.env may override the gate modes etc.) ──
set -a
# shellcheck disable=SC1091
[[ -f "$HERE/replay.env" ]] && source "$HERE/replay.env"
REDIS_URL="$URL"; EXEC_MODE=paper; ACCOUNT_MODE=paper; EXEC_LIVE_ENABLED=0; CLOUD_REDIS_URL=""
SCRIPMASTER_PATH="$RUN_DIR/OpenAPIScripMaster.json"; SCRIPMASTER_NO_REFRESH=1
JE_DB_PATH="$RUN_DIR/trade_journal.sqlite3"
LOG_DIR="$RUN_DIR/logs"; LOG_TO_FILE=0; LOG_LEVEL="${LOG_LEVEL:-INFO}"
PYTHONUNBUFFERED=1; PYTHONIOENCODING=utf-8; PYTHONUTF8=1; ARCHIVE_TZ=Asia/Kolkata
set +a

echo "Replay $DAY  (fake clock starts $CLOCK_START IST, offset ${OFFSET}s)  Redis $URL"
cd "$APP"
fk "$PY" "$HERE/replay_market.py" prepare --day "$DAY" --redis-url "$URL" --run-dir "$RUN_DIR" \
  --history-days "$HISTORY_DAYS" | tee "$RUN_DIR/prepare.log"

# ── workers: the run_all.sh list minus live sources / archivers ──
while IFS='|' read -r name cmd; do
  [[ "$SKIP" == *" $name "* ]] && continue
  [[ "$cmd" == python3\ * ]] || continue
  read -r -a argv <<< "${cmd#python3 }"
  fk nohup "$PY" "${argv[@]}" >> "$RUN_DIR/logs/$name.log" 2>&1 &
  PIDS+=($!)
done < <(sed -nE 's/^[[:space:]]*start "([^"]+)" (python3 [^\\]*)$/\1|\2/p' "$APP/run_all.sh")
echo "Started ${#PIDS[@]} workers (logs: $RUN_DIR/logs)"
sleep 10

# ── feed the day (blocks until --to) ──
fk "$PY" "$HERE/replay_market.py" feed --day "$DAY" --redis-url "$URL" --to "$TO" | tee "$RUN_DIR/feed.log"

echo "Feed finished; letting the pipeline settle ${SETTLE_SEC}s (EOD exits, journal) ..."
sleep "$SETTLE_SEC"

"$PY" "$HERE/daily_report.py" --redis-url "$URL" --out "$RUN_DIR/report" --label "replay $DAY"
