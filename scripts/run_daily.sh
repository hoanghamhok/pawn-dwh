#!/usr/bin/env bash
# Load one day without Airflow. Without an argument that is yesterday, which suits cron:
#   0 1 * * *  /opt/pawn-dwh/scripts/run_daily.sh
set -euo pipefail
cd "$(dirname "$0")/.."
[ -d .venv/bin ] && export PATH="$PWD/.venv/bin:$PATH"

day="${1:-$(TZ=Asia/Ho_Chi_Minh date -d yesterday +%F)}"
mkdir -p logs
exec 9> logs/run.lock
flock -n 9 || { echo "Another run is still busy." >&2; exit 1; }

find logs -name 'run-*.log' -mtime +30 -delete
python -m pipeline run --from "$day" --to "$day" 2>&1 | tee "logs/run-$day.log"
