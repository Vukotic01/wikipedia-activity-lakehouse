# python:3.11 + pip PySpark instead of apache/spark: that image ships another Python minor (ADR-011).
FROM eclipse-temurin:17-jre-jammy AS java

FROM python:3.11-slim-bookworm
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl procps \
    && rm -rf /var/lib/apt/lists/*

COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark \
    SPARK_CONF_DIR=/opt/spark-conf \
    PYTHONUNBUFFERED=1
ENV PATH="${JAVA_HOME}/bin:${PATH}"

COPY spark/requirements.txt spark/download_jars.sh /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    && bash /tmp/download_jars.sh "${SPARK_HOME}/jars"

COPY spark/conf /opt/spark-conf
COPY spark/jobs /opt/jobs
RUN useradd --create-home --uid 1000 spark
USER spark
WORKDIR /home/spark

CMD ["sh", "-c", "exec spark-submit --master 'local[*]' --driver-memory ${SPARK_DRIVER_MEMORY:-1536m} /opt/jobs/stream_recentchange.py"]
