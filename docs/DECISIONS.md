# DECISIONS — Architecture Decision Records

Template for new entries:

```
## ADR-NNN: <title>
- Status: proposed | accepted | superseded by ADR-XXX
- Date: YYYY-MM-DD
- Context: <problem and constraints>
- Decision: <what we chose>
- Alternatives: <what we rejected and why>
- Consequences: <trade-offs, follow-ups>
```

---

## ADR-001: Lakehouse on object storage + DuckDB warehouse
- Status: accepted
- Context: Must run free and locally on a laptop, yet demonstrate lake + warehouse concepts.
- Decision: Bronze/silver Parquet on S3-compatible storage (lake); gold models built by dbt into a
  DuckDB file (warehouse).
- Alternatives: Postgres as warehouse (row store, slower for analytics); ClickHouse (extra heavy service);
  cloud warehouses (not free/local).
- Consequences: Single-writer DuckDB → serving copy for the dashboard (ADR-005). dbt models are
  portable to Snowflake/BigQuery with minimal changes.

## ADR-002: SeaweedFS instead of MinIO
- Status: accepted
- Context: MinIO community edition stopped publishing images/binaries (Oct 2025) and its repository
  was archived in 2026.
- Decision: SeaweedFS with its S3 gateway (`weed server -s3`), Apache-2.0 licensed.
- Alternatives: Garage (lighter, fewer S3 features), RustFS (alpha), building MinIO from source.
- Consequences: Code uses only the S3 API, so storage can be swapped (e.g. AWS S3) via config.

## ADR-003: Spark local mode, batch jobs inside the Airflow container
- Status: accepted
- Context: RAM budget ≤ 10 GB; a standalone Spark cluster would add master/worker containers.
- Decision: `spark-stream` runs `local[*]` in its own container; batch jobs run with
  `spark-submit --master local[2]` inside the Airflow image (Java + PySpark installed).
- Alternatives: Spark standalone + SparkSubmitOperator (more memory); DuckDB for batch (less Spark showcase).
- Consequences: Airflow image is larger; job code is shared via a mounted `spark/jobs` directory.

## ADR-004: Silver partitioned by event_date only
- Status: accepted
- Context: ~1,000 wikis; partitioning by wiki would create thousands of tiny files per day.
- Decision: Partition by `event_date`; sort by `wiki, event_ts` within files for min/max pruning.
- Alternatives: `event_date/wiki` (small-file problem), bucketing (not supported by DuckDB reads).
- Consequences: Per-wiki queries rely on row-group statistics; measured in benchmarks.

## ADR-005: Atomic serving copy of the DuckDB warehouse
- Status: accepted
- Context: DuckDB allows one read-write process; the dashboard must not conflict with dbt runs.
- Decision: dbt writes `warehouse.duckdb`; after success, copy to a temp file and atomically rename to
  `warehouse_serving.duckdb`, which the dashboard opens read-only.
- Alternatives: Export gold to Parquet and read with DuckDB in-memory (also valid; more files).
- Consequences: Dashboard shows the last successful build; storage doubles for gold (small).

## ADR-006: Streaming silver is a preview; reconcile is authoritative
- Status: accepted
- Context: Streaming dedup only covers the watermark window; late events beyond it would be dropped.
- Decision: Nightly `reconcile_silver` rebuilds D-1 and D-2 from bronze with full dedup and overwrites.
- Alternatives: Larger watermark (more state/memory), MERGE into table formats (Iceberg/Delta, v2).
- Consequences: Late events up to ~48 h are captured; dbt incremental lookback matches (2 days).

## ADR-007: Parquet now, Iceberg as v2
- Status: accepted
- Context: Iceberg adds ACID, schema evolution and time travel but also catalog setup complexity.
- Decision: Plain Hive-partitioned Parquet for v1; document Iceberg migration as roadmap item.
- Consequences: Partition overwrite is not atomic across readers; acceptable for a single-user local system.

## ADR-008: Temporary accounts count as anonymous
- Status: accepted
- Date: 2026-12-25
- Context: Wikimedia replaced public IP addresses of logged-out editors with temporary accounts (`~2026-12345-67`). An IP-only rule would report almost no anonymous edits.
- Decision: `is_anonymous` = IP address OR a user name matching `^~\d{4}-`. IPs are still hashed; temporary names are already pseudonyms and stay as they are.
- Alternatives: Hash temporary names too (loses nothing, but hides that they are public pseudonyms).
- Consequences: Q2 keeps its meaning. DATA_CONTRACTS §3 updated.

## ADR-009: IP addresses are masked in titles and comments too
- Status: accepted
- Date: 2026-12-25
- Context: `User talk:1.2.3.4` and "Reverted edits by 1.2.3.4" leak an IP even when `user_name` is hashed.
- Decision: Replace IPs with `[ip]` in every comment, and in titles of the Special, User and User talk namespaces.
- Alternatives: Drop those columns (needed for articles and the revert heuristic).
- Consequences: Four-part version numbers in comments are masked as well; harmless.

## ADR-010: Streaming writes through foreachBatch, not the file sink
- Status: accepted
- Date: 2026-12-25
- Context: The built-in Parquet sink keeps a `_spark_metadata` log in the target directory, and Spark reads only the files listed there. After reconcile or compaction rewrites a partition, Spark would look for deleted files and ignore new ones.
- Decision: Both queries use `foreachBatch` with the normal batch writer.
- Alternatives: File sink into a separate directory; a table format (v2, ADR-007).
- Consequences: Delivery is at-least-once: a crash between write and checkpoint can repeat a batch. Bronze allows that by contract, reconcile removes it from silver.

## ADR-011: Spark image built from python:3.11 and pip PySpark
- Status: accepted
- Date: 2026-12-25
- Context: The stack requires one Python minor everywhere, which the prebuilt Spark images do not guarantee.
- Decision: `python:3.11-slim-bookworm` + Temurin 17 + `pyspark==3.5.10`, with the connector jars from `spark/download_jars.sh`.
- Alternatives: Official `apache/spark` image with a second Python installed.
- Consequences: The Airflow image installs exactly the same PySpark and jars, so stream and batch cannot drift apart.

## ADR-012: Airflow 3.3.2, separate virtualenvs, memory split
- Status: accepted
- Date: 2026-12-25
- Context: Since 3.4.0 the Airflow images use a hardened Debian 13 base, which is harder to extend. Airflow 3 also needs a separate DAG processor.
- Decision: Stay on 3.3.2 (Debian bookworm). PySpark and dbt live in `/opt/venvs/*`. Limits: API 1 GB, DAG processor 768 MB, scheduler 2.5 GB (it runs the tasks); Kafka reduced to 1 GB. Total of all limits: 9.9 GB.
- Alternatives: `airflow standalone` (one container, development only).
- Consequences: Upgrade to 3.4+ is a separate task.

## ADR-013: Gold holds finished UTC days only
- Status: accepted
- Date: 2026-12-25
- Context: The stream adds rows to today's silver partition while dbt runs. Models built seconds apart would disagree and the relationship tests would fail at random. Half a day also looks like a drop on every chart.
- Decision: `int_edits_enriched` filters out the current UTC day and deduplicates by `event_id`. `make preview` sets `include_today` for the first day of the project. Dimensions are built after the fact table.
- Alternatives: Snapshot silver before the build.
- Consequences: The dashboard shows yesterday, not today. For live numbers, query silver.

## ADR-014: Local-only access, named volumes
- Status: accepted
- Date: 2026-12-25
- Context: The UIs have no login.
- Decision: Every published port binds to 127.0.0.1; Airflow uses SimpleAuthManager with `all_admins`. `producer_state/` and `warehouse/` are named volumes instead of host folders, which avoids UID/permission problems.
- Alternatives: FAB auth manager with an admin user.
- Consequences: Do not expose the ports. Use `docker compose cp` to take the DuckDB file out.

## ADR-015: No dbt packages
- Status: accepted
- Date: 2026-12-25
- Context: Only a surrogate key was needed from dbt_utils.
- Decision: Own one-line macro `surrogate_key`; no `packages.yml`, no `dbt deps`.
- Alternatives: dbt_utils.
- Consequences: CI and the containers need no access to the dbt hub.
