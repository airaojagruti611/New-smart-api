#!/usr/bin/env bash
# Zip ONLY the code the client needs (Phases 1-4b incl. 2b). Never includes .env, credentials, logs, data or venv.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="${1:-$ROOT/scenario_lab/dist/option_rider_phase1.zip}"
STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT
B="$STAGE/option_rider_phase1"
mkdir -p "$B/angel_md_redis" "$B/scenario_lab/lab" "$B/scenario_lab/tests"
cp -r "$ROOT/angel_md_redis/app" "$B/angel_md_redis/"
cp "$ROOT"/angel_md_redis/{sectors.json,charges.json} "$B/angel_md_redis/"
cp "$ROOT"/scenario_lab/{run_all.py,phase1.py,curate_fyers.py,replay_fyers.py,phase2_labels.py,phase2b_exit_learning.py,phase3_baselines.py,phase4_model.py,phase4b_backtest.py,download_fyers.py,requirements-client.txt,CLIENT_RUN.md,README.md} "$B/scenario_lab/"
cp "$ROOT"/scenario_lab/lab/*.py "$ROOT"/scenario_lab/lab/*.json "$B/scenario_lab/lab/"
cp "$ROOT"/scenario_lab/tests/{__init__.py,test_fyers.py,test_replay.py,test_phases_2_4.py,test_adaptive_lab.py,test_exit_learning.py} "$B/scenario_lab/tests/"
cp "$ROOT"/{AI_LEARNING_AGENT_PLAN.md,BACKTEST_AND_AI_GUIDE.md,JOURNAL_FYERS_TEST_PLAN.md} "$B/"
find "$B" -name "__pycache__" -type d -prune -exec rm -rf {} +
find "$B" \( -name ".env*" -o -name "*.pem" -o -name "*token*" -o -name "*.log" \) -print -delete
mkdir -p "$(dirname "$OUT")"
rm -f "$OUT"
(cd "$STAGE" && python3 -c "import shutil,sys; shutil.make_archive(sys.argv[1][:-4], 'zip', '.', 'option_rider_phase1')" "$OUT")
echo "$OUT"
