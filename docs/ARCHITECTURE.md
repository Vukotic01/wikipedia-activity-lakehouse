# ARCHITECTURE — Wikipedia Activity Lakehouse

## 1. Diagram

```
                [Wikimedia EventStreams — recentchange (SSE)]
                                   │
                          producer (Python)
                                   │  key = wiki
                                   ▼
                 Kafka (KRaft, 1 broker)
                 ├── wiki.recentchange.raw   (6 partitions, 7 d)
                 └── wiki.recentchange.dlq   (1 partition, 14 d)  ◄── invalid events
                                   │
                    spark-stream (Structured Streaming, local mode)
                                   │
         ┌─────────────── SeaweedFS (S3 API) · bucket "lakehouse" ───────────────┐
         │  bronze/recentchange/   raw, append-only        (DATA LAKE)          │
         │  silver/recentchange/   clean, deduplicated     (DATA LAKE)          │
         │  _checkpoints/          streaming state                              │
         └──────────────────────────────────────────────────────────────────────┘
                                   │
        Airflow daily_pipeline:  reconcile_silver → compact_bronze → dbt build → publish
                                   │
                  DuckDB warehouse  (warehouse.duckdb)   (DATA WAREHOUSE — gold)
                  dims · facts · aggregates built by dbt
                                   │  atomic copy
                        warehouse_serving.duckdb (read-only)
                                   │
                          dashboard (Streamlit)
```

Lake = bronze + silver Parquet on S3-compatible storage.
Warehouse = gold models in DuckDB built by dbt. Together: a **lakehouse**.

## 2. Technology stack (fixed)

| Area | Technology | Notes |
|---|---|---|
| Language | Python 3.11, SQL | Same Python minor in every image |
| Messaging | Apache Kafka, KRaft mode | Official `apache/kafka` image, single broker |
| Stream + batch processing | Apache Spark 3.5.x (PySpark) | Official Spark image; local mode; Kafka + S3A connectors |
| Object storage | SeaweedFS with S3 gateway | `chrislusf/seaweedfs`; replaces retired MinIO CE |
| File format | Apache Parquet (Snappy) | Hive-style partitions |
| Orchestration | Apache Airflow (official image) | LocalExecutor, Postgres metadata DB |
| Metadata DB | PostgreSQL | Airflow only |
| Transformations | dbt-core + dbt-duckdb | Installed in an isolated venv inside the Airflow image |
| Warehouse / query engine | DuckDB | `httpfs` extension for S3 |
| Dashboard | Streamlit | Reads serving DuckDB file |
| Infra | Docker Compose, GNU Make | Compose profiles: core, orch, dash, tools |
| Quality | ruff, pytest, dbt tests, pre-commit | |
| CI | GitHub Actions | lint + unit tests + dbt build on fixtures |
| Optional tool | Kafka UI (`kafbat/kafka-ui`) | Compose profile `tools` only |

Pinned versions live in `docs/VERSIONS.md`. Spark's `hadoop-aws` and
`aws-java-sdk-bundle` jars MUST match the Hadoop version bundled with the chosen Spark build.

## 3. Components

| Service | Image / build | Responsibility | Mem limit |
|---|---|---|---|
| `kafka` | `apache/kafka` | Event buffer, replay, decoupling | 1 GB |
| `kafka-init` | `apache/kafka` (one-shot) | Create topics with configured partitions/retention | — |
| `seaweedfs` | `chrislusf/seaweedfs` | S3-compatible object storage (`weed server -s3`) | 1 GB |
| `s3-init` | `amazon/aws-cli` (one-shot) | Create bucket `lakehouse` | — |
| `producer` | `./producer` | SSE → Kafka | 256 MB |
| `spark-stream` | `./spark` | Streaming job Kafka → bronze/silver/DLQ | 2.5 GB |
| `postgres` | `postgres` | Airflow metadata | 384 MB |
| `airflow` (api, scheduler, dag-processor, init) | `./airflow` (extends official image with Java 17, PySpark, jars, dbt venv) | Orchestrate batch Spark jobs + dbt | 4.3 GB total (ADR-012) |
| `dashboard` | `./dashboard` | Streamlit UI | 512 MB |
| `kafka-ui` | `kafbat/kafka-ui` (profile `tools`) | Inspect topics | 512 MB |

Batch Spark jobs run **inside the Airflow container** via `spark-submit --master local[2]`
(BashOperator). The job code is mounted from `./spark/jobs` into both `spark-stream` and Airflow,
so stream and batch share the same transformation module (`spark/jobs/lib/`).

## 4. Data flow

1. Producer reads SSE, publishes raw JSON to `wiki.recentchange.raw` (key = wiki).
2. `spark-stream` micro-batch (60 s):
   - writes raw messages + Kafka metadata to `bronze/recentchange/ingest_date=…/ingest_hour=…/`,
   - parses + validates; invalid → `wiki.recentchange.dlq`; canary → dropped (counted),
   - valid → watermark 10 min, dedup by `event_id` → `silver/recentchange/event_date=…/`.
3. Airflow `daily_pipeline` at 02:30 UTC:
   - `reconcile_silver` for D-1 and D-2 (authoritative overwrite from bronze),
   - `compact_bronze` for D-2,
   - `dbt build` (incremental, lookback 2 days) into `warehouse.duckdb`,
   - `publish_serving_db`: copy to temp file, then atomic rename to `warehouse_serving.duckdb`.
4. Dashboard reads `warehouse_serving.duckdb` read-only.

Why a serving copy: DuckDB allows one writer; the dashboard must never block or be blocked by dbt.

## 5. Storage layout (bucket `lakehouse`)

```
s3://lakehouse/
├── bronze/recentchange/ingest_date=YYYY-MM-DD/ingest_hour=HH/part-*.snappy.parquet
├── silver/recentchange/event_date=YYYY-MM-DD/part-*.snappy.parquet
└── _checkpoints/stream_recentchange/{bronze,silver}/
```

Named Docker volumes (ADR-014): `warehouse` (`warehouse.duckdb`, `warehouse_serving.duckdb`) and
`producer-state` (`last_event_id`).

Partitioning rule: silver is partitioned **by `event_date` only** (not by wiki — ~1,000 wikis
would create tiny files). Within a partition, files are sorted by `wiki, event_ts` to make
DuckDB/Parquet min-max pruning effective. See ADR-004.

## 6. Repository structure

```
wikipedia-activity-lakehouse/
  .dockerignore
  .env.example
  .gitignore
  .pre-commit-config.yaml
  CLAUDE.md
  KICKOFF_PROMPT.md
  Makefile
  README.md
  docker-compose.yml
  pyproject.toml
  requirements-dev.txt
  .github/
    workflows/
      ci.yml
  airflow/
    Dockerfile
    requirements-dbt.txt
    dags/
      backfill.py
      common.py
      daily_pipeline.py
    tests/
      test_dags.py
  dashboard/
    Dockerfile
    app.py
    queries.py
    requirements.txt
    tests/
      test_dashboard.py
  dbt/
    wiki_lakehouse/
      dbt_project.yml
      profiles.yml
      fixtures/            # synthetic Parquet sample for CI
      macros/
        event_date_window.sql
        surrogate_key.sql
      models/
        intermediate/
          _intermediate.yml
          int_edits_enriched.sql
        marts/
          _marts.yml
          agg_activity_hourly.sql
          agg_bot_vs_human_daily.sql
          agg_edit_wars_daily.sql
          agg_largest_edits_daily.sql
          agg_new_pages_daily.sql
          agg_top_articles_daily.sql
          dim_date.sql
          dim_user.sql
          dim_wiki.sql
          fct_changes.sql
        staging/
          _sources.yml
          _staging.yml
          stg_recentchange.sql
      tests/
        assert_fact_is_fresh.sql
        assert_fact_matches_silver.sql
        assert_no_raw_ip_addresses.sql
        assert_user_type_shares_sum_to_100.sql
  docs/
    ARCHITECTURE.md
    CONVENTIONS.md
    DATA_CONTRACTS.md
    DECISIONS.md
    PROJECT_OVERVIEW.md
    SPEC.md
    TASKS.md
    VERSIONS.md
    benchmarks.md
    img/
  producer/
    Dockerfile
    requirements.txt
    producer/
      __init__.py
      config.py
      kafka_sink.py
      logs.py
      main.py
      sse_client.py
      state.py
    tests/
      test_producer.py
  scripts/
    backfill.sh
    check_idempotency.sh
    gold_fingerprint.py
    lake.py
    layer_counts.py
    make_fixtures.py
    replay_load_test.py
    reset.sh
    status.sh
    benchmark/
      run.py
  spark/
    Dockerfile
    download_jars.sh
    requirements.txt
    conf/
      spark-defaults.conf
    jobs/
      compact_bronze.py
      reconcile_silver.py
      stream_recentchange.py
      lib/
        __init__.py
        config.py
        io.py
        logging.py
        parse.py
        schemas.py
        transform.py
    tests/
      conftest.py
      test_batch_jobs.py
      test_parse_transform.py
      test_stream.py
```

## 7. Ports (host)

| Service | Port |
|---|---|
| Kafka (external listener) | 9094 |
| SeaweedFS S3 | 8333 |
| SeaweedFS master UI | 9333 |
| Airflow UI | 8080 |
| Streamlit | 8501 |
| Kafka UI (tools) | 8085 |

Containers talk over the compose network by service name (`kafka:9092`, `http://seaweedfs:8333`).

## 8. Key configuration

- Spark S3A: `fs.s3a.endpoint=http://seaweedfs:8333`, `fs.s3a.path.style.access=true`,
  `fs.s3a.connection.ssl.enabled=false`, credentials from env,
  `spark.sql.sources.partitionOverwriteMode=dynamic`.
- DuckDB: `INSTALL httpfs; LOAD httpfs;` + `s3_endpoint`, `s3_url_style='path'`, `s3_use_ssl=false`
  (configured in the dbt profile `settings`).
- Kafka topics are created by `kafka-init`, never auto-created (`auto.create.topics.enable=false`).
