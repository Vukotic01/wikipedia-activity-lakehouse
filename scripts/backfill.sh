#!/usr/bin/env bash
# Trigger the `backfill` DAG for a date range and wait for the result.
set -euo pipefail
cd "$(dirname "$0")/.."

START="${1:?usage: backfill.sh YYYY-MM-DD YYYY-MM-DD}"
END="${2:?usage: backfill.sh YYYY-MM-DD YYYY-MM-DD}"
for day in "$START" "$END"; do
  [[ "$day" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo "Not a date: $day" >&2; exit 2; }
done

RUN_ID="backfill_${START}_${END}_$(date +%s)"
airflow() { docker compose exec -T airflow-scheduler airflow "$@"; }

airflow dags trigger backfill --run-id "$RUN_ID" --conf "{\"start\": \"$START\", \"end\": \"$END\"}" >/dev/null
echo "Started $RUN_ID (details: http://localhost:8080/dags/backfill)"

while true; do
  state=$(airflow dags list-runs backfill -o json 2>/dev/null | python3 -c "
import json, sys
print(next((r['state'] for r in json.load(sys.stdin) if r['run_id'] == '$RUN_ID'), 'unknown'))" || echo unknown)
  case "$state" in
    success) echo "Backfill finished."; exit 0 ;;
    failed) echo "Backfill FAILED, see the Airflow UI." >&2; exit 1 ;;
    *) echo "  state: $state"; sleep 15 ;;
  esac
done
