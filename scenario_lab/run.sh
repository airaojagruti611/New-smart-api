#!/usr/bin/env bash
# Run a scenario_lab script with the live pipeline's Python environment.
#   ./run.sh fetch_history.py --probe SBIN
set -euo pipefail
LAB="$(cd "$(dirname "$0")" && pwd)"
PY="$(cd "$LAB/../angel_md_redis/venv/bin" && pwd)/python"
cd "$LAB"
exec "$PY" "$@"
