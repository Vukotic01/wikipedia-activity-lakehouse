# Wikipedia Activity Lakehouse — Project Specification

**Author:** Veljko Vukotić · **Version:** 2.0 · **December 2026**
**Purpose:** portfolio project for a Data Engineer position (junior+ / medior)

---

## 1. Summary

A platform that collects **every edit on Wikipedia in real time**, cleans it,
stores it in a local **lakehouse**, and turns it into analytics-ready tables and a dashboard.

Everything is **free and open-source**, runs locally on a laptop and starts with one command (`make up`).
No cloud account, credit card or API key is needed.

**What the project demonstrates to an employer:**

- processing **millions of real events**, not synthetic data,
- **streaming and batch** processing in one system,
- **data lake and data warehouse** (lakehouse architecture, bronze / silver / gold),
- **reliability**: duplicates, late data, idempotency, backfills, dead-letter queue,
- **quality**: dbt tests, unit tests, CI,
- **measured performance** and **documented decisions**.

---

## 2. Questions the system answers

| # | Question | Where the answer lives |
|---|---|---|
| 1 | Which articles are edited the most today, per language? | `agg_top_articles_daily` |
| 2 | What share of edits comes from bots, registered humans and anonymous users? | `agg_bot_vs_human_daily` |
| 3 | How many new pages are created per day? | `agg_new_pages_daily` |
| 4 | Where are "edit wars" happening (many reverts within 24 h)? | `agg_edit_wars_daily` |
| 5 | What are the largest edits (text added / removed)? | `agg_largest_edits_daily` |
| 6 | What is the hourly activity rhythm per language? | `agg_activity_hourly` |

---

## 3. Data source

**Wikimedia EventStreams** (`recentchange`): a public, free stream with no API key.
Every edit on any Wikipedia arrives as a JSON message as soon as it happens.

- Volume: roughly 20–40 events per second, i.e. **2–3 million per day**.
- Project target: run the stream for 2–3 days → **5–10 million events**.
- Usage rules: descriptive `User-Agent` with contact info, one connection, resume via `Last-Event-ID`.

---

## 4. Architecture

```
          [Wikipedia EventStreams API]
                       │
                Python producer            ← listens to the stream, sends to Kafka
                       │
                     Kafka ──────► dead-letter topic   ← invalid messages
                       │
       Spark Structured Streaming          ← cleans, validates, removes duplicates
                       │
   ┌──────── SeaweedFS (local S3) ───────────┐
   │  BRONZE  raw data          (DATA LAKE)  │
   │  SILVER  cleaned data      (DATA LAKE)  │
   └─────────────────────────────────────────┘
                       │
   Airflow (nightly): reconcile → compaction → dbt build
                       │
        DuckDB  —  GOLD tables   (DATA WAREHOUSE)
                       │
              Streamlit dashboard
```

**Data lake** = bronze and silver Parquet files on object storage.
**Data warehouse** = gold tables built by dbt in a DuckDB database.
Together they form a **lakehouse**.

> Note: **SeaweedFS** is used instead of MinIO. MinIO stopped publishing free Docker images in 2025
> and its repository was archived in 2026. SeaweedFS exposes the same S3 API, so the code does not change.

---

## 5. What each component does

| Component | What it does, in plain words |
|---|---|
| **Producer (Python)** | Listens to the Wikipedia stream and forwards every message to Kafka unchanged. If the connection drops, it resumes exactly where it stopped. |
| **Kafka** | A "mailbox" between the producer and processing. Messages wait until Spark picks them up, so nothing is lost. |
| **Dead-letter topic** | A "bin" for broken messages, with the reason they were rejected. They never crash the system. |
| **Spark Streaming** | Every 60 s it picks up new messages, turns JSON into columns, drops duplicates and bad data, and writes bronze and silver. |
| **SeaweedFS (S3)** | File storage; a local replacement for Amazon S3. |
| **Bronze** | Raw data exactly as it arrived. Nothing is deleted; used for reprocessing. |
| **Silver** | Cleaned data: one row = one edit, correct types, no duplicates, IP addresses replaced by a hash. |
| **Airflow** | The "scheduler". Every night it runs reconciliation of previous days, small-file compaction and dbt, in the right order. |
| **Reconcile** | Nightly job that rebuilds silver for the previous two days from bronze and captures late data. |
| **dbt + DuckDB** | SQL models that turn silver data into gold tables and test them. |
| **Gold (warehouse)** | Final tables: dimensions (`dim_*`), a fact table (`fct_changes`) and aggregates (`agg_*`). |
| **Streamlit** | A web page with charts that reads the gold tables. |

---

## 6. Example: one edit through the layers

```
BRONZE   {"meta":{"id":"7f3c…","dt":"2026-11-04T14:02:11Z"},"wiki":"dewiki",
          "title":"Bundestag","user":"Max123","bot":false,"length":{"old":50213,"new":50480},…}

SILVER   event_id | event_ts | wiki   | title     | user_name | is_bot | bytes_delta
         7f3c…    | 14:02:11 | dewiki | Bundestag | Max123    | false  | +267

GOLD     wiki   | title     | edits | distinct_editors | rank
         dewiki | Bundestag | 138   | 41               | 1

DASHBOARD  table "Most edited articles today"
```

(Values are illustrative.)

---

## 7. ETL / ELT scripts and languages

The pipeline follows an **ELT** pattern: data is loaded raw first (bronze) and transformed afterwards
(silver, gold), so transformations can be fixed and replayed without re-downloading data.

| Step | Scripts | Language |
|---|---|---|
| Extract (Wikipedia → Kafka) | `producer/` | Python |
| Load + Transform (stream) | `spark/jobs/stream_recentchange.py`, `spark/jobs/lib/` | Python (PySpark) |
| Transform (nightly batch) | `spark/jobs/reconcile_silver.py`, `compact_bronze.py` | Python (PySpark) |
| Transform into warehouse (gold) | `dbt/wiki_lakehouse/models/*.sql` | SQL (dbt) |
| Orchestration | `airflow/dags/daily_pipeline.py` | Python |
| Dashboard | `dashboard/app.py` | Python |
| Helper scripts | `scripts/` (status, backfill, load test, benchmarks) | Bash / Python |

Estimated size of own code: about 1,000–1,500 lines of Python and SQL. Infrastructure
(Kafka, SeaweedFS, Airflow, Postgres) is configuration only, in `docker-compose.yml`.

---

## 8. Technologies

| Area | Technology | Why |
|---|---|---|
| Language | Python 3.11, SQL | The standard languages of data engineering |
| Streaming | Apache Kafka (KRaft) | Industry standard; durable, replayable |
| Processing | Apache Spark 3.5 (PySpark) | Same API for stream and batch; watermarking, deduplication |
| Storage | SeaweedFS (S3 API) + Parquet | Free local S3; columnar, compressed format |
| Orchestration | Apache Airflow | Scheduling, dependencies, retries, backfills, UI |
| Warehouse | dbt + DuckDB | Tested SQL models; fast serverless analytical engine |
| Dashboard | Streamlit | Lightweight Python dashboard |
| Infrastructure | Docker Compose, Makefile | Everything with one command |
| Quality | pytest, ruff, dbt tests, GitHub Actions | Tests and automatic checks on every push |

**Resources:** 8–10 GB RAM for the full stack (16 GB laptop recommended), 10–20 GB disk.

---

## 9. Reliability — how the system handles problems

| Problem | Solution |
|---|---|
| Connection to Wikipedia drops | Producer resumes from the last `Last-Event-ID` |
| Spark crashes | Messages wait in Kafka (7 days); Spark resumes from its checkpoint |
| Duplicates | Removed by `event_id`, in the stream and again in nightly reconcile |
| Late data | Stream waits 10 min; anything later is captured by reconcile (up to ~48 h) |
| Broken messages | Routed to the dead-letter topic with a reason |
| Re-running the same day | Idempotent: whole partitions are overwritten, result is identical |
| Reprocessing past days | `make backfill START=… END=…` |
| Many small files | Nightly compaction merges them into large files |
| Dashboard and dbt at the same time | Dashboard reads a separate copy of the database that is swapped atomically |
| Privacy | IP addresses of anonymous editors are replaced by a hash in silver |

---

## 10. Dashboard

| View | Type | What it shows |
|---|---|---|
| KPI cards | numbers | Edits today, new pages, bot share, active wikis |
| Hourly activity | line chart | Daily rhythm per language |
| Most edited articles | table | What is "hot" today; often follows the news |
| Bots vs humans | stacked bar | Who makes the edits on each wiki |
| Edit wars | table | Articles editors are "fighting" over |
| Largest edits | table | Large additions and deletions, often vandalism |
| New pages | bar chart | Which Wikipedias grow the fastest |

Filters: date and wiki. The dashboard is the "shop window"; the core value of the project is the pipeline.

---

## 11. Development plan

| Phase | What is built | Duration (approx.) |
|---|---|---|
| 0 | Repository structure, versions, Makefile | 1–2 days |
| 1 | Kafka + SeaweedFS in Docker | 2–3 days |
| 2 | Producer | 2–3 days |
| 3 | Spark streaming: bronze, DLQ, silver | 1 week |
| 4 | Reconcile and compaction | 3–4 days |
| 5 | dbt warehouse (gold) | 1 week |
| 6 | Airflow orchestration and backfill | 3–4 days |
| 7 | Dashboard | 1–2 days |
| 8 | CI, benchmarks, README | 3–4 days |

Roughly **5–6 weeks** alongside a full-time job. After phase 5 the project is CV-ready.

---

## 12. Project output

1. **GitHub repository** that anyone can start with `make up`.
2. **A running system**: data flows in and is processed continuously.
3. **Data in the lake and the warehouse**: millions of rows through bronze, silver and gold.
4. **Dashboard** with charts.
5. **Documentation**: README, decision records (ADRs), measured benchmarks, dbt docs.
6. **Green CI badge.**

---

## 13. Seniority

The same technologies appear in junior portfolios too. **Medior level shows in the execution:**
handled duplicates and late data, idempotency and backfills, a dimensional model,
tests, CI, measured numbers and justified decisions — all of which are part of this specification.

**Interview questions you should be able to answer about this project:**

1. What happens if Spark crashes in the middle of processing?
2. How do you know there are no duplicates in silver?
3. Why Parquet on object storage instead of Postgres?
4. How would you reprocess last Tuesday?
5. What would you change with 100x more data?
6. What is the difference between a data lake, a warehouse and a lakehouse?

---

## 14. Out of scope and future work

**Intentionally excluded:** Kubernetes, cloud deployment, pageview dumps (billions of rows), machine learning.

**Possible v2 upgrades:** Apache Iceberg tables, Schema Registry (Avro), Prometheus + Grafana,
AWS deployment with Terraform.

---

## 15. CV entry draft (fill in numbers only after measuring)

> **Wikipedia Activity Lakehouse** — Python · Kafka · Spark · Airflow · dbt · DuckDB
> End-to-end streaming + batch lakehouse on live Wikipedia edit events. Processes X M+ events with
> Kafka and Spark Structured Streaming into partitioned Parquet (bronze/silver) and a dbt-modelled
> DuckDB warehouse (gold), orchestrated with Airflow. Handles late and duplicate events with
> watermarking, a dead-letter queue and idempotent backfills; compaction and partitioning cut query
> time from A s to B s.
