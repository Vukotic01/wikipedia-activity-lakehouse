#!/usr/bin/env bash
# Adds the Kafka and S3A connectors to a pip-installed PySpark. Used by both the Spark and the
# Airflow image, so streaming and batch run on identical jars.
# hadoop-aws must equal the Hadoop bundled with Spark (3.3.4 for Spark 3.5).
set -euo pipefail

JARS_DIR="${1:?usage: download_jars.sh <pyspark/jars dir>}"
MAVEN="https://repo1.maven.org/maven2"
SPARK="3.5.10"
SCALA="2.12"

for path in \
  "org/apache/spark/spark-sql-kafka-0-10_${SCALA}/${SPARK}/spark-sql-kafka-0-10_${SCALA}-${SPARK}.jar" \
  "org/apache/spark/spark-token-provider-kafka-0-10_${SCALA}/${SPARK}/spark-token-provider-kafka-0-10_${SCALA}-${SPARK}.jar" \
  "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar" \
  "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar" \
  "org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" \
  "com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"
do
  echo "Downloading ${path##*/}"
  curl -fsSL --retry 3 -o "${JARS_DIR}/${path##*/}" "${MAVEN}/${path}"
done
