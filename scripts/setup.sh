#!/usr/bin/env bash
# First-time setup: create the tables, let the fake source systems live until 30 November 2026, and load that history.
# The daily runs continue from 1 December.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -d /opt/venv/bin ] && export PATH="/opt/venv/bin:$PATH"

history_end=2026-11-30
python -m pipeline init
if [ -n "$(python -m pipeline last-day)" ]; then
    echo "The history is already loaded."
    exit 0
fi
python -m simulator bootstrap --until "$history_end"
python -m pipeline run --from "$history_end" --to "$history_end"
