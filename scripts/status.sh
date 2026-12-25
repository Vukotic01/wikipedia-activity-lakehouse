#!/usr/bin/env bash
# Container health, topics, stream lag and row counts per layer.
set -uo pipefail
cd "$(dirname "$0")/.."

running() { docker compose ps --status running --services 2>/dev/null | grep -qx "$1"; }

echo "== Containers"
docker compose --profile '*' ps --format 'table {{.Service}}\t{{.Status}}'

if running kafka; then
  echo; echo "== Kafka: messages retained per partition end offset"
  docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic-partitions 'wiki.recentchange.raw,wiki.recentchange.dlq'
fi

if running spark-stream; then
  echo; echo "== Last stream batches (lag_seconds = age of the newest message in the batch)"
  docker compose logs --no-log-prefix --tail 500 spark-stream | grep -E '"(bronze|silver)_batch"' | tail -4
fi

if running airflow-scheduler; then
  echo; echo "== Rows in the latest partition of each layer"
  docker compose exec -T airflow-scheduler /opt/venvs/dbt/bin/python /opt/scripts/layer_counts.py
fi
