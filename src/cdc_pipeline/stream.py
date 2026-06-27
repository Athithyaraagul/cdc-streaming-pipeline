"""
stream.py

The streaming runtime entrypoint. Reads the Debezium CDC topic from Kafka as
a Spark Structured Streaming source, and for each micro-batch applies the
SCD2 merge into the Delta dimension via `foreachBatch`.

`foreachBatch` is the right tool here because a streaming query can't issue a
Delta MERGE directly — but inside foreachBatch each micro-batch is a normal
(bounded) DataFrame, so we can run arbitrary batch logic including MERGE.

Run (inside the spark container):
    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.2.0 \
        src/cdc_pipeline/stream.py

Exactly-once semantics come from two things working together:
  - Structured Streaming's checkpoint (tracks which Kafka offsets are done)
  - Delta MERGE being idempotent on re-processed offsets (the close/insert
    conditions are no-ops if the change was already applied)
"""

import logging

from pyspark.sql import SparkSession

from cdc_pipeline.config import PipelineConfig
from cdc_pipeline.scd2 import create_empty_dimension, merge_scd2
from cdc_pipeline.schemas import deduplicate_changes, parse_debezium

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s :: %(message)s",
)
log = logging.getLogger("cdc_pipeline.stream")


def build_spark(app_name: str = "cdc-customers-scd2") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Keeps small-file count sane on a demo-sized stream
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def make_batch_processor(spark: SparkSession, cfg: PipelineConfig):
    """Returns the foreachBatch callback closed over spark + config."""

    def process_batch(batch_df, batch_id: int):
        count = batch_df.count()
        if count == 0:
            log.info("Batch %s empty, skipping.", batch_id)
            return

        log.info("Batch %s: %s raw Kafka records", batch_id, count)

        changes = parse_debezium(batch_df)
        deduped = deduplicate_changes(changes)

        n_changes = deduped.count()
        log.info("Batch %s: %s deduplicated change rows", batch_id, n_changes)

        merge_scd2(spark, cfg.dim_table_path, deduped)
        log.info("Batch %s: SCD2 merge applied.", batch_id)

    return process_batch


def main() -> None:
    cfg = PipelineConfig.from_env()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    log.info("Ensuring SCD2 dimension exists at %s", cfg.dim_table_path)
    create_empty_dimension(spark, cfg.dim_table_path)

    log.info(
        "Starting stream from %s topic=%s",
        cfg.kafka_bootstrap_servers, cfg.kafka_topic,
    )

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
        .option("subscribe", cfg.kafka_topic)
        .option("startingOffsets", cfg.starting_offsets)
        .option("maxOffsetsPerTrigger", cfg.max_offsets_per_trigger)
        .load()
    )

    query = (
        raw.writeStream
        .foreachBatch(make_batch_processor(spark, cfg))
        .option("checkpointLocation", cfg.checkpoint_location)
        .trigger(processingTime=cfg.trigger_interval)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
