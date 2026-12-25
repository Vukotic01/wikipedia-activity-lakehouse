# Wikipedia Activity Lakehouse

> Local, open-source streaming + batch lakehouse on live Wikipedia edit events.
> Kafka · Spark Structured Streaming · SeaweedFS (S3) · Parquet · Airflow · dbt · DuckDB · Streamlit

## Overview

Collects every edit on Wikimedia wikis as it happens, keeps the raw events, cleans them, and builds
tested analytics tables and a dashboard: most edited articles, bot share, edit wars, largest edits.

## Architecture

![Architecture](docs/img/architecture.png)

Details: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## Quickstart

Needs Docker with Compose v2.24+, about 10 GB of free RAM and 20 GB of disk.

```bash
cp .env.example .env      # set WIKI_USER_AGENT (your e-mail or repo URL) and change the secrets
make up                   # the first build downloads several images
make status               # after a few minutes: rows in bronze and silver
make preview              # build gold now instead of waiting for the nightly run
```

| UI | Address |
|---|---|
| Dashboard | http://localhost:8501 |
| Airflow | http://localhost:8080 |
| Kafka UI (`make tools`) | http://localhost:8085 |

The nightly run starts at 02:30 UTC and processes the previous two days.

## Tests

```bash
make dev                  # once: two virtualenvs (needs Python 3.11 and Java 17)
make test                 # ruff, dbt build on fixtures, producer + Spark + dashboard tests
```

## What it demonstrates

- **No lost events:** the resume position is saved only after Kafka confirms delivery.
- **Duplicates and late data:** a fast streaming preview, then an authoritative nightly rebuild.
- **Idempotency:** every batch step replaces whole partitions; `make check-idempotency` proves it.
- **Bad data:** invalid events go to a dead-letter topic with a reason code.
- **Safe publishing:** a failed dbt test never reaches the dashboard.

## Data model
See [`docs/DATA_CONTRACTS.md`](docs/DATA_CONTRACTS.md).

## Design decisions
See [`docs/DECISIONS.md`](docs/DECISIONS.md) (15 ADRs).

## Benchmarks
See [`docs/benchmarks.md`](docs/benchmarks.md) - measured numbers only.

## Screenshots
_TBD_

## Roadmap
- Apache Iceberg tables (ADR-007)
- Schema Registry (Avro)
- Prometheus + Grafana metrics
- Cloud deployment (S3, MWAA, EMR Serverless) with Terraform
