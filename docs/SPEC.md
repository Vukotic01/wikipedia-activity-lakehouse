# SPEC — Wikipedia Activity Lakehouse

Version 1.0 · Status: approved for implementation

## 1. Purpose

A local, end-to-end data platform that ingests **every edit on Wikimedia wikis in real time**,
processes it with streaming and batch jobs, stores it in a local **lakehouse**
(object storage + Parquet + a DuckDB warehouse) and exposes analytics-ready tables and a dashboard.

It is a portfolio project for a **Data Engineer (junior+/medior)** role. The goal is not only
"it works", but to demonstrate production-grade practices: idempotency, backfills, late and
duplicate data handling, data quality tests, CI, measured performance and documented decisions.

## 2. Business questions the system answers

| # | Question | Gold model |
|---|---|---|
| Q1 | Which articles are edited the most today, per wiki? | `agg_top_articles_daily` |
| Q2 | What share of edits is made by bots vs registered humans vs anonymous users? | `agg_bot_vs_human_daily` |
| Q3 | How many new pages are created per wiki per day? | `agg_new_pages_daily` |
| Q4 | Where are "edit wars" happening (many reverts in 24 h)? | `agg_edit_wars_daily` |
| Q5 | What are the largest edits (bytes added/removed)? | `agg_largest_edits_daily` |
| Q6 | What is the hourly activity rhythm per wiki? | `agg_activity_hourly` |

## 3. Data source

- **Wikimedia EventStreams**, stream `recentchange`
  `https://stream.wikimedia.org/v2/stream/recentchange`
- Protocol: HTTP Server-Sent Events (SSE), one JSON object per event. Free, public, no key.
- Expected volume: roughly 20–40 events/s, ~2–3 million events/day (verify and record in benchmarks).
- Usage rules: descriptive `User-Agent` with contact, one connection, reconnect with backoff,
  resume using `Last-Event-ID`.
- Target dataset for the portfolio: run ingestion for 2–3 days → 5–10 million events.

## 4. Functional requirements

### FR-1 Ingestion (producer)
- FR-1.1 Connect to EventStreams and publish every event, unchanged, to Kafka topic
  `wiki.recentchange.raw`, message key = `wiki` field (fallback `unknown`).
- FR-1.2 Persist the last received SSE event id to a volume at most every 5 s / 500 events;
  on restart resume with the `Last-Event-ID` header.
- FR-1.3 Reconnect with exponential backoff + jitter (1 s → max 60 s) on any network error
  or HTTP ≥ 400; honour `Retry-After`.
- FR-1.4 Kafka producer: `acks=all`, idempotence enabled, compression enabled.
- FR-1.5 Log throughput counters every 60 s (received, published, errors, reconnects).
- FR-1.6 Graceful shutdown on SIGTERM (flush Kafka, persist last event id).

### FR-2 Stream processing (Spark Structured Streaming)
- FR-2.1 Read `wiki.recentchange.raw`; micro-batch trigger 60 s (configurable).
- FR-2.2 Write every message, unchanged, to **bronze** (append-only Parquet), with Kafka metadata.
- FR-2.3 Parse and validate events against the contract in `DATA_CONTRACTS.md`.
  Invalid events → Kafka topic `wiki.recentchange.dlq` with `error_reason`, original payload,
  and Kafka coordinates. Canary/test events (e.g. `meta.domain == "canary"`) are dropped and counted.
- FR-2.4 Valid events → **silver** (near-real-time copy), deduplicated by `event_id`
  with a 10-minute event-time watermark.
- FR-2.5 Checkpoints stored in object storage; restart resumes without loss or duplication in bronze.
- FR-2.6 Log per-micro-batch metrics: input rows, valid, invalid, dropped, duration.

### FR-3 Batch processing (Spark, triggered by Airflow)
- FR-3.1 `reconcile_silver(date)`: rebuild the silver partition `event_date = date` from bronze
  (ingest dates `date` and `date + 1`), deduplicate by `event_id`, apply all silver transformations,
  and **overwrite** that partition only. Output file count bounded (target 64–256 MB files).
  This is the authoritative silver; the streaming silver is a fast preview that reconcile replaces.
- FR-3.2 `compact_bronze(date)`: rewrite one bronze `ingest_date` partition into fewer, larger files
  without changing content (row count and checksum verified before swap).

### FR-4 Warehouse modelling (dbt + DuckDB)
- FR-4.1 dbt project `wiki_lakehouse` using `dbt-duckdb`; reads silver Parquet from object storage.
- FR-4.2 Layers: `staging` → `intermediate` → `marts` (dims, facts, aggregates) per `DATA_CONTRACTS.md`.
- FR-4.3 Incremental models reprocess a lookback window (`var('lookback_days')`, default 2)
  using delete+insert by `event_date` → idempotent.
- FR-4.4 Every model has a description and tests (generic + at least 3 custom/singular tests overall).
- FR-4.5 After a successful build, the warehouse file is published atomically to a read-only
  serving copy used by the dashboard.

### FR-5 Orchestration (Airflow)
- FR-5.1 DAG `daily_pipeline`, schedule daily 02:30 UTC, `catchup=False`, `max_active_runs=1`.
  Tasks: `reconcile_silver(D-1)` and `reconcile_silver(D-2)` → `compact_bronze(D-2)` →
  `dbt_build` → `dbt_test_report` → `publish_serving_db`.
- FR-5.2 Backfill: `make backfill START=… END=…` runs the same logic for each date in the range
  (Airflow backfill or a parameterised DAG run). Running it twice yields identical results.
- FR-5.3 Retries: 2 with 5-minute delay; task failure is visible in the Airflow UI and logs.

### FR-6 Dashboard (Streamlit)
- FR-6.1 Reads only gold tables from the serving DuckDB file (read-only connection).
- FR-6.2 Pages/sections: KPI cards, hourly activity line chart, top articles table,
  bot vs human stacked bar, edit wars table, largest edits table, new pages bar chart.
- FR-6.3 Filters: date (default: latest complete day), wiki (multi-select, default top 5 by volume).

### FR-7 Operations
- FR-7.1 `make` targets listed in `CLAUDE.md` §5.
- FR-7.2 `make status` prints container health, consumer lag of the Spark query (if available),
  and row counts per layer for the latest date.

## 5. Non-functional requirements

| ID | Requirement | Target / rule |
|---|---|---|
| NFR-1 | Local only | Runs with Docker Compose on a 16 GB laptop; total RAM ≤ 10 GB |
| NFR-2 | Cost | 100% free and open-source; no accounts, no keys |
| NFR-3 | Reproducibility | All versions pinned; one-command start |
| NFR-4 | No data loss | Kafka retention 7 days; bronze append-only; checkpoints in object storage |
| NFR-5 | Idempotency | All batch steps overwrite whole partitions; verified by test |
| NFR-6 | Late data | Streaming accepts ≤ 10 min lateness; reconcile covers ≥ 24 h lateness |
| NFR-7 | Data quality | DLQ share < 0.1 %; dbt tests fail the DAG on `error` severity |
| NFR-8 | Latency | Event → streaming silver < 2 min (p95) |
| NFR-9 | Throughput | Stream job sustains ≥ 500 events/s (replay test) |
| NFR-10 | Observability | Structured JSON logs; per-batch metrics; Airflow UI |
| NFR-11 | Privacy | Anonymous IPs hashed in silver and beyond |
| NFR-12 | Portability | S3 API only (no SeaweedFS-specific calls) so storage can be swapped for AWS S3 |

## 6. Out of scope

Kubernetes, cloud deployment, Wikipedia pageview dumps, machine learning, authentication on
local UIs beyond defaults, Iceberg/Delta (possible v2, see `DECISIONS.md`).

## 7. Deliverables

1. Git repository with all code, configs and docs (structure in `ARCHITECTURE.md` §6).
2. Running pipeline via `make up`.
3. Gold tables in the DuckDB warehouse + Streamlit dashboard.
4. `README.md` (overview, diagram, quickstart, design decisions, benchmarks, screenshots).
5. `docs/benchmarks.md` with measured numbers, `docs/DECISIONS.md` with ADRs.
6. dbt docs (`make dbt-docs`) and a green GitHub Actions CI.
