"""
schemas.py

Defines the Spark schema for the Debezium change-event envelope and the
parsing logic that turns a raw Kafka message value (JSON string) into a
flat, typed DataFrame of changes.

A Debezium envelope for a Postgres row change, as actually emitted by
Debezium 3.x with key/value converter schemas disabled (our connector
config), looks like (trimmed, confirmed against a live connector):

    {
      "before": { ...row state before change, null for inserts... },
      "after":  { ...row state after change, null for deletes... },
      "source": { "ts_ms": ..., "lsn": ..., "table": "customers", ... },
      "op": "c" | "u" | "d" | "r",   # create / update / delete / read(snapshot)
      "ts_ms": 1700000000000,        # when the connector processed it
      "transaction": null
    }

Note there is NO "payload" wrapper at the top level — that wrapper only
appears when `*.converter.schemas.enable=true`, which embeds a Kafka Connect
schema alongside the payload. Our connector config sets schemas.enable=false
(common for a JSON, non-Avro setup), so the fields above sit directly at the
JSON root.

We keep the parsing logic here, separate from the streaming runtime in
`stream.py`, so it can be unit-tested against static DataFrames without a
running Kafka/Spark cluster.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

# Schema of the business row (matches inventory.customers in the source DB)
CUSTOMER_ROW_SCHEMA = StructType([
    StructField("customer_id", IntegerType()),
    StructField("first_name", StringType()),
    StructField("last_name", StringType()),
    StructField("email", StringType()),
    StructField("country", StringType()),
    StructField("credit_limit", DoubleType()),
    StructField("updated_at", LongType()),  # Debezium emits timestamps as epoch micros/millis
])

# Schema of the Debezium "source" metadata block we care about
SOURCE_SCHEMA = StructType([
    StructField("ts_ms", LongType()),
    StructField("lsn", LongType()),
    StructField("table", StringType()),
    StructField("db", StringType()),
])

# Flat envelope schema — no "payload" wrapper (schemas.enable=false)
DEBEZIUM_ENVELOPE_SCHEMA = StructType([
    StructField("before", CUSTOMER_ROW_SCHEMA),
    StructField("after", CUSTOMER_ROW_SCHEMA),
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
    StructField("source", SOURCE_SCHEMA),
])


def parse_debezium(raw_df: DataFrame) -> DataFrame:
    """
    Parse raw Kafka records (with a string `value` column containing the
    Debezium JSON envelope) into a flat change DataFrame.

    Input columns expected: `value` (string), `timestamp` (Kafka ingest time).
    Output columns: one row per change event, with the post-change business
    columns plus CDC metadata (`op`, `source_ts_ms`, `lsn`, `is_delete`).

    For DELETE events the `after` block is null, so we fall back to `before`
    to recover the key (and last-known column values) of the deleted row.
    """
    parsed = raw_df.select(
        F.from_json(F.col("value").cast("string"), DEBEZIUM_ENVELOPE_SCHEMA).alias("env"),
        F.col("timestamp").alias("kafka_ts"),
    ).select("env.*", "kafka_ts")

    # Coalesce after/before so DELETEs still carry the row identity.
    # `op` codes: c=create, u=update, d=delete, r=snapshot read
    changes = parsed.select(
        F.col("op"),
        F.col("ts_ms").alias("event_ts_ms"),
        F.col("source.ts_ms").alias("source_ts_ms"),
        F.col("source.lsn").alias("lsn"),
        F.col("source.table").alias("source_table"),
        F.coalesce(F.col("after.customer_id"), F.col("before.customer_id")).alias("customer_id"),
        F.coalesce(F.col("after.first_name"), F.col("before.first_name")).alias("first_name"),
        F.coalesce(F.col("after.last_name"), F.col("before.last_name")).alias("last_name"),
        F.coalesce(F.col("after.email"), F.col("before.email")).alias("email"),
        F.coalesce(F.col("after.country"), F.col("before.country")).alias("country"),
        F.coalesce(F.col("after.credit_limit"), F.col("before.credit_limit")).alias("credit_limit"),
        (F.col("op") == "d").alias("is_delete"),
    ).filter(
        # Drop any envelope we couldn't parse a key out of (defensive).
        F.col("customer_id").isNotNull()
    )

    return changes


def deduplicate_changes(changes_df: DataFrame) -> DataFrame:
    """
    Within a single micro-batch, the same key may appear multiple times
    (e.g. two quick updates). For an SCD2 merge we only want the *latest*
    state per key in this batch, ordered by the source LSN (log sequence
    number) which is monotonic per Postgres transaction log.

    Using a window function here rather than groupBy keeps all columns.
    """
    from pyspark.sql.window import Window

    w = Window.partitionBy("customer_id").orderBy(
        F.col("lsn").desc_nulls_last(),
        F.col("source_ts_ms").desc_nulls_last(),
    )
    return (
        changes_df
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
