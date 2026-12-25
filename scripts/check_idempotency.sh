#!/usr/bin/env bash
# Run the same backfill twice and compare the gold tables (row count + content hash).
set -euo pipefail
cd "$(dirname "$0")/.."

fingerprint() {
  docker compose exec -T airflow-scheduler /opt/venvs/dbt/bin/python /opt/scripts/gold_fingerprint.py
}

scripts/backfill.sh "$1" "$2"; first=$(fingerprint)
scripts/backfill.sh "$1" "$2"; second=$(fingerprint)

echo "$second"
if [[ "$first" == "$second" ]]; then
  echo "OK: both runs produced identical gold tables"
else
  diff <(echo "$first") <(echo "$second") || true
  echo "NOT idempotent" >&2
  exit 1
fi
