#!/usr/bin/env bash
# submit_stream.sh
# Submits the CDC streaming job inside the spark container with the Kafka and
# Delta packages on the classpath. Run via: make stream
set -euo pipefail

SPARK_KAFKA_PKG="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
DELTA_PKG="io.delta:delta-spark_2.12:3.2.0"

# --py-files expects a .zip/.egg or individual .py files, not a source
# directory, so it can't be used to make the cdc_pipeline package importable.
# PYTHONPATH does that correctly for a local (non-cluster) spark-submit.
export PYTHONPATH="/app/src:${PYTHONPATH:-}"

exec /opt/spark/bin/spark-submit \
  --packages "${SPARK_KAFKA_PKG},${DELTA_PKG}" \
  --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
  --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
  /app/src/cdc_pipeline/stream.py
