#!/usr/bin/env bash
set -euo pipefail

# Adjust if your Spark is in a container; this is for local spark-submit on host.
SPARK_PACKAGES="\
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\
org.apache.hadoop:hadoop-aws:3.3.4,\
com.amazonaws:aws-java-sdk-bundle:1.12.262"

ICEBERG_PACKAGES="\
org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.1,\
org.apache.iceberg:iceberg-nessie:1.5.1"

export BROKERS=${BROKERS:-localhost:9092}

case "${1:-}" in
  bronze)
    echo ">>> Running Stream 1 (Kafka → raw MinIO)"
    spark-submit \
      --packages "${SPARK_PACKAGES}" \
      spark/jobs/kafka_to_raw.py
    ;;
  silver)
    echo ">>> Running Stream 2 (Kafka → Iceberg via Nessie)"
    spark-submit \
      --packages "${SPARK_PACKAGES},${ICEBERG_PACKAGES}" \
      spark/jobs/kafka_to_iceberg_flatten.py
    ;;
  *)
    echo "Usage: $0 {bronze|silver}"
    exit 1
    ;;
esac
