# VERSIONS — pinned versions

Fill during Phase 0. Every cell must contain an exact, verified version (no `latest`).
Update this file whenever a version changes, with the reason in the "Notes" column.

| Component | Image / package | Version | Notes |
|---|---|---|---|
| Python | `python:3.11-slim-bookworm` | 3.11 | same minor in all images |
| Kafka | `apache/kafka` | 4.3.1 | KRaft; tag named in the Kafka docs |
| SeaweedFS | `chrislusf/seaweedfs` | 4.59 | from the GitHub release tags; confirm on first pull |
| AWS CLI (init only) | `amazon/aws-cli` | 2.44.8 | from the GitHub release tags; confirm on first pull |
| Spark | pip `pyspark` on `python:3.11-slim-bookworm` | 3.5.10 | ADR-011 |
| Hadoop (bundled with Spark) | — | 3.3.4 | read from `pyspark/jars/hadoop-client-api-3.3.4.jar` |
| `hadoop-aws` jar | Maven | 3.3.4 | must equal Hadoop version |
| `aws-java-sdk-bundle` jar | Maven | 1.12.262 | version required by that `hadoop-aws` |
| `spark-sql-kafka-0-10` | Maven | 2.12 / 3.5.10 | plus `spark-token-provider-kafka-0-10`, `kafka-clients` 3.4.1, `commons-pool2` 2.11.1 |
| PySpark | PyPI | 3.5.10 | must equal Spark version |
| confluent-kafka | PyPI | 2.16.2 | producer, load test |
| httpx | PyPI | 0.29.0 | HTTP; SSE parsing is our own 20 lines (`sse_client.py`) |
| Airflow | `apache/airflow` | 3.3.2-python3.11 | ADR-012 |
| PostgreSQL | `postgres` | 17.6-bookworm | Airflow metadata; confirm on first pull |
| Java | `eclipse-temurin` | 17-jre-jammy | copied into the Spark and Airflow images |
| dbt-core | PyPI | 1.12.8 | isolated venv |
| dbt-duckdb | PyPI | 1.12.0 | |
| DuckDB | PyPI | 1.5.6 | same version in dbt venv and dashboard; 2.0 is not needed yet |
| Streamlit | PyPI | 1.69.0 | |
| Kafka UI (optional) | `kafbat/kafka-ui` | v1.5.1 | profile `tools`; confirm on first pull |
| ruff | PyPI | 0.17.8 | |
| pytest | PyPI | 9.2.0 | |
