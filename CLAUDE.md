# CLAUDE.md

Local streaming + batch lakehouse for Wikimedia edit events. See `README.md` for setup.

## Layout
- `producer/`: SSE stream to Kafka
- `spark/jobs/`: streaming ingest, silver reconcile, bronze compaction
- `dbt/wiki_lakehouse/`: gold models on DuckDB
- `airflow/dags/`: daily pipeline and backfill
- `dashboard/`: Streamlit, reads the serving copy only

## Commands
- `make dev`: create the virtualenvs (Python 3.11, Java 17)
- `make test`: ruff, dbt build on fixtures, pytest
- `make up` / `make down`: start or stop the stack
- `make backfill START=YYYY-MM-DD END=YYYY-MM-DD`

## Invariants
- Bronze is append-only and is the replay source.
- Batch jobs overwrite whole partitions, so reruns are safe.
- Raw IP addresses never go beyond bronze.
- Pin all image and package versions (`docs/VERSIONS.md`).
- Record non-obvious design choices in `docs/DECISIONS.md`.

## Style
- Ruff, type hints on public functions, structured JSON logs.
- Configuration comes from environment variables.
- dbt: lowercase SQL, CTEs, every model documented and tested.
