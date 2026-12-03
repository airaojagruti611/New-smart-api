#!/usr/bin/env bash
# Option 1 — start the full pipeline in PAPER mode with every new gate in shadow.
# Each evening:   python backtest/daily_report.py --day YYYY-MM-DD
# After 2-4 weeks: python backtest/daily_report.py --day 2026-12-08..2026-12-31
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
set -a
# shellcheck disable=SC1091
source "$HERE/paper_forward.env"
set +a
if [[ "${EXEC_MODE}" != "paper" ]]; then echo "paper_forward.env must keep EXEC_MODE=paper"; exit 1; fi
exec "$HERE/../angel_md_redis/run_all.sh" "$@"
