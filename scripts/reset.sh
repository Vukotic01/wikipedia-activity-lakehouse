#!/usr/bin/env bash
# The only code path that deletes bronze. Asks first.
set -euo pipefail
cd "$(dirname "$0")/.."

read -r -p "This deletes ALL data (Kafka, lake, warehouse, Airflow). Type 'reset' to continue: " answer
[[ "$answer" == "reset" ]] || { echo "Cancelled."; exit 1; }
docker compose --profile '*' down --volumes --remove-orphans
