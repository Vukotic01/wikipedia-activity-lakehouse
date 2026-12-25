FROM eclipse-temurin:17-jre-jammy AS java

FROM apache/airflow:3.3.2-python3.11

USER root
COPY --from=java /opt/java/openjdk /opt/java/openjdk
# Created here so the named volume inherits the airflow owner.
RUN mkdir -p /opt/warehouse /opt/venvs && chown -R airflow:0 /opt/warehouse /opt/venvs
USER airflow

# Spark and dbt get their own virtualenvs: their dependencies clash with Airflow's constraints.
COPY spark/requirements.txt spark/download_jars.sh airflow/requirements-dbt.txt /tmp/reqs/
RUN python -m venv /opt/venvs/spark \
    && /opt/venvs/spark/bin/pip install --no-cache-dir -r /tmp/reqs/requirements.txt \
    && bash /tmp/reqs/download_jars.sh /opt/venvs/spark/lib/python3.11/site-packages/pyspark/jars
RUN python -m venv /opt/venvs/dbt \
    && /opt/venvs/dbt/bin/pip install --no-cache-dir -r /tmp/reqs/requirements-dbt.txt \
    && /opt/venvs/dbt/bin/python -c "import duckdb; duckdb.sql('install httpfs')"

COPY spark/conf /opt/spark-conf
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/venvs/spark/lib/python3.11/site-packages/pyspark \
    SPARK_CONF_DIR=/opt/spark-conf \
    PYSPARK_PYTHON=/opt/venvs/spark/bin/python \
    DBT_PROFILES_DIR=/opt/dbt \
    DBT_TARGET_PATH=/opt/warehouse/dbt_target \
    DBT_LOG_PATH=/opt/warehouse/dbt_logs
