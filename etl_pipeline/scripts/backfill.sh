#!/bin/bash
# ==============================================================
# scripts/backfill.sh
# ==============================================================
# Trigger a historical backfill of the automated_etl_pipeline DAG.
#
# Usage:
#   ./scripts/backfill.sh <start-date> <end-date>
#
# Example:
#   ./scripts/backfill.sh 2024-01-01 2024-01-31
#
# Prerequisites:
#   - Docker containers must be running:  cd docker && docker-compose up -d
#   - The scheduler container name is:   etl_pipeline-airflow-scheduler-1
#     (verify with: docker ps | grep scheduler)
# ==============================================================

set -euo pipefail

START_DATE="${1:-}"
END_DATE="${2:-}"

if [[ -z "$START_DATE" || -z "$END_DATE" ]]; then
    echo "ERROR: start-date and end-date are required."
    echo ""
    echo "Usage:   $0 <start-date> <end-date>"
    echo "Example: $0 2024-01-01 2024-01-31"
    exit 1
fi

echo "========================================================"
echo "Backfill: automated_etl_pipeline"
echo "  From : $START_DATE"
echo "  To   : $END_DATE"
echo "========================================================"

docker exec etl_pipeline-airflow-scheduler-1 \
    airflow dags backfill automated_etl_pipeline \
    --start-date "$START_DATE" \
    --end-date   "$END_DATE" \
    --reset-dagruns

echo ""
echo "Backfill complete!"
