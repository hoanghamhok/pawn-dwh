#!/usr/bin/env bash
# Wait until Airflow has loaded the first day by itself, then see whether the dashboard answers. Used by CI.
set -euo pipefail
cd "$(dirname "$0")/.."
for _ in $(seq 60); do
    day=$(docker compose exec -T airflow /opt/venv/bin/python -m pipeline last-day 2> /dev/null || true)
    if [[ "$day" > "2026-11-30" ]]; then
        echo "Loaded up to $day"
        curl -fsS http://localhost:8501/_stcore/health
        exit 0
    fi
    sleep 10
done
echo "No day was loaded within ten minutes." >&2
exit 1
