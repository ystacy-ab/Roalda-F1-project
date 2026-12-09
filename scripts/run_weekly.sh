#!/usr/bin/env bash
# Local scheduler entry point (cron / launchd). Incremental: only new sessions are downloaded and processed.
#   crontab:  0 6 * * MON  /path/to/final_project/scripts/run_weekly.sh
set -euo pipefail
cd "$(dirname "$0")/.."
source .venv/bin/activate
mkdir -p logs
python -m f1lab run --profile "${F1LAB_PROFILE:-local}" >> "logs/pipeline_$(date +%Y%m%d).log" 2>&1
