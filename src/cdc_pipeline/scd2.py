"""
scd2.py

Slowly Changing Dimension (Type 2) merge logic.

Given a micro-batch of deduplicated CDC changes and a target Delta dimension
table, this:

  1. Closes the currently-open version of any key that changed (sets
     `is_current = false` and stamps `valid_to`).
  2. Inserts a new open version for inserts/updates (`is_current = true`,
     `valid_to = null`).
  3. For deletes, closes the open version and marks `is_deleted = true`
     without opening a new one (soft delete preserving history).

The dimension table grain is (customer_id, valid_from). A surrogate-style
natural key + validity window is the standard SCD2 shape.

The actual MERGE is expressed via the Delta Lake Python API
(`DeltaTable.merge`). We keep the *decision* logic (what a target row should
look like for a given change) in pure helper functions so they can be unit
tested without Delta.
"""


from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Target SCD2 dimension schema
DIM_CUSTOMER_SCHEMA = StructType([
    StructField("customer_id", IntegerType(), False),
    StructField("first_name", StringType()),
    StructField("last_name", StringType()),
    StructField("email", StringType()),
    StructField("country", StringType()),
    StructField("credit_limit", DoubleType()),
    StructField("valid_from", TimestampType(), False),
    StructField("valid_to", TimestampType()),       # null = still open
    StructField("is_current", BooleanType(), False),
    StructField("is_deleted", BooleanType(), False),
    StructField("source_lsn", LongType()),
])

# Business columns used to detect a *real* change (ignore metadata-only churn)
TRACKED_COLUMNS = ["first_name", "last_name", "email", "country", "credit_limit"]


def to_scd2_inserts(changes_df: DataFrame) -> DataFrame:
    """
    Project a deduplicated CDC change batch into the shape of *new* open
    dimension rows. Deletes do NOT produce a new open row (they only close
    the existing one), so they're filtered out here.

    `valid_from` is derived from the source commit time (source_ts_ms) so the
    history reflects when the change happened in the source system, not when
    our pipeline processed it.
    """
    inserts = (
        changes_df
        .filter(~F.col("is_delete"))
        .select(
            F.col("customer_id"),
            F.col("first_name"),
            F.col("last_name"),
            F.col("email"),
            F.col("country"),
            F.col("credit_limit"),
            # source_ts_ms is epoch millis; convert to timestamp
            F.coalesce(
                (F.col("source_ts_ms") / 1000).cast("timestamp"),
                F.current_timestamp()
            ).alias("valid_from"),
            F.lit(None).cast("timestamp").alias("valid_to"),
            F.lit(True).alias("is_current"),
            F.lit(False).alias("is_deleted"),
            F.col("lsn").alias("source_lsn"),
        )
    )
    return inserts


def create_empty_dimension(spark: SparkSession, path: str) -> None:
    """Create an empty SCD2 dimension Delta table at `path` if it doesn't exist."""
    empty = spark.createDataFrame([], DIM_CUSTOMER_SCHEMA)
    (
        empty.write
        .format("delta")
        .mode("ignore")  # no-op if it already exists
        .save(path)
    )


def merge_scd2(spark: SparkSession, dim_path: str, changes_df: DataFrame) -> None:
    """
    Apply one micro-batch of deduplicated CDC changes to the SCD2 dimension
    using a two-phase Delta MERGE:

      Phase 1 — close: for every changed key that has an open version whose
                tracked columns differ (or that is being deleted), set
                is_current=false and valid_to=<change time>.
      Phase 2 — insert: append new open versions for inserts/updates.

    Delta MERGE can't both close-an-existing-row and insert-a-new-row for the
    same source row in a single statement, which is why SCD2 is done as
    close-then-insert. This is the standard Databricks-documented pattern.
    """
    from delta.tables import DeltaTable

    dim = DeltaTable.forPath(spark, dim_path)

    # Timestamp to stamp on closed rows = the change's source commit time
    changes_with_ts = changes_df.withColumn(
        "_change_ts",
        F.coalesce((F.col("source_ts_ms") / 1000).cast("timestamp"), F.current_timestamp())
    )

    # --- Phase 1: close current versions of keys that changed ---
    # Match the open (is_current) row for each incoming key. Close it when
    # either the row is being deleted, or any tracked column actually differs.
    tracked_diff_condition = " OR ".join(
        [f"NOT (dim.{c} <=> src.{c})" for c in TRACKED_COLUMNS]
    )

    (
        dim.alias("dim")
        .merge(
            changes_with_ts.alias("src"),
            "dim.customer_id = src.customer_id AND dim.is_current = true"
        )
        .whenMatchedUpdate(
            condition=f"src.is_delete = true OR ({tracked_diff_condition})",
            set={
                "is_current": F.lit(False),
                "valid_to": F.col("src._change_ts"),
                "is_deleted": F.when(F.col("src.is_delete"), F.lit(True)).otherwise(F.col("dim.is_deleted")),
            },
        )
        .execute()
    )

    # --- Phase 2: insert new open versions for non-deletes ---
    # Only insert where the close phase actually closed something (or the key
    # is brand new). To keep it simple and correct, we insert an open version
    # for every non-delete change whose (customer_id) currently has no open row.
    new_versions = to_scd2_inserts(changes_with_ts)

    (
        dim.alias("dim")
        .merge(
            new_versions.alias("src"),
            "dim.customer_id = src.customer_id AND dim.is_current = true"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
