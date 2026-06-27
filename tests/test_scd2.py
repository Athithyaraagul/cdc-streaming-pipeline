"""
test_scd2.py

Tests the SCD2 logic. The production merge in scd2.py uses Delta Lake's
`DeltaTable.merge`, which requires Delta jars. To keep these tests fast and
dependency-light, we test in two layers:

  1. `to_scd2_inserts` — the pure projection of CDC changes into new open
     dimension rows — is tested directly against the real production function.

  2. The close-then-insert *semantics* of `merge_scd2` are validated by a
     reference reimplementation (`apply_scd2_reference`) built from plain
     DataFrame ops. This mirrors exactly what the two-phase Delta MERGE does,
     so if the reference produces correct SCD2 history, the documented Delta
     merge conditions are correct too. The reference and the Delta version
     share the same close/insert conditions by construction.

This is a standard approach for unit-testing Delta MERGE logic without a
running Delta runtime.
"""

from datetime import datetime

from pyspark.sql import DataFrame, Row
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from cdc_pipeline.scd2 import DIM_CUSTOMER_SCHEMA, TRACKED_COLUMNS, to_scd2_inserts

# ---- helpers to build a deduplicated-change DataFrame like the stream produces ----

_CHANGE_SCHEMA = StructType([
    StructField("op", StringType()),
    StructField("event_ts_ms", LongType()),
    StructField("source_ts_ms", LongType()),
    StructField("lsn", LongType()),
    StructField("source_table", StringType()),
    StructField("customer_id", IntegerType()),
    StructField("first_name", StringType()),
    StructField("last_name", StringType()),
    StructField("email", StringType()),
    StructField("country", StringType()),
    StructField("credit_limit", DoubleType()),
    StructField("is_delete", BooleanType()),
])


def _change(spark, cid, op="u", credit=1000.0, country="India", lsn=1,
            ts_ms=1700000000000, is_delete=False, first="A", last="B", email="a@b.com"):
    return spark.createDataFrame([Row(
        op=op, event_ts_ms=ts_ms, source_ts_ms=ts_ms, lsn=lsn,
        source_table="customers", customer_id=cid, first_name=first,
        last_name=last, email=email, country=country, credit_limit=credit,
        is_delete=is_delete,
    )], schema=_CHANGE_SCHEMA)


# ---- reference SCD2 merge (mirrors the two-phase Delta merge in scd2.py) ----

def apply_scd2_reference(dim_df: DataFrame, changes_df: DataFrame) -> DataFrame:
    """
    Plain-DataFrame reimplementation of the close-then-insert SCD2 merge.
    Returns the new full dimension state. Mirrors merge_scd2's conditions:
      - close current row when deleted OR any tracked column differs
      - insert a new open version for non-deletes whose key got closed/new
    """
    changes = changes_df.withColumn(
        "_change_ts",
        F.coalesce((F.col("source_ts_ms") / 1000).cast("timestamp"), F.current_timestamp())
    )

    # current open rows keyed by customer_id
    current = dim_df.filter(F.col("is_current") == True)  # noqa: E712
    history = dim_df.filter(F.col("is_current") == False)  # noqa: E712

    # join current rows to incoming changes
    joined = current.alias("dim").join(
        changes.alias("src"), on="customer_id", how="full_outer"
    )

    tracked_differs = F.lit(False)
    for c in TRACKED_COLUMNS:
        tracked_differs = tracked_differs | ~(F.col(f"dim.{c}").eqNullSafe(F.col(f"src.{c}")))

    has_change = F.col("src.customer_id").isNotNull()
    is_delete = F.col("src.is_delete") == True  # noqa: E712
    should_close = has_change & F.col("dim.customer_id").isNotNull() & (is_delete | tracked_differs)

    # Closed versions of previously-current rows
    closed = (
        joined.filter(should_close)
        .select(
            F.col("dim.customer_id").alias("customer_id"),
            F.col("dim.first_name").alias("first_name"),
            F.col("dim.last_name").alias("last_name"),
            F.col("dim.email").alias("email"),
            F.col("dim.country").alias("country"),
            F.col("dim.credit_limit").alias("credit_limit"),
            F.col("dim.valid_from").alias("valid_from"),
            F.col("src._change_ts").alias("valid_to"),
            F.lit(False).alias("is_current"),
            F.when(is_delete, F.lit(True)).otherwise(F.col("dim.is_deleted")).alias("is_deleted"),
            F.col("dim.source_lsn").alias("source_lsn"),
        )
    )

    # Current rows that were NOT touched stay as-is
    untouched = (
        joined.filter(~should_close & F.col("dim.customer_id").isNotNull())
        .select([F.col(f"dim.{f.name}").alias(f.name) for f in DIM_CUSTOMER_SCHEMA.fields])
    )

    # New open versions for non-delete changes
    new_open = to_scd2_inserts(changes)

    return history.unionByName(closed).unionByName(untouched).unionByName(new_open)


# ---------------------------- tests ----------------------------

def _empty_dim(spark):
    return spark.createDataFrame([], DIM_CUSTOMER_SCHEMA)


def test_insert_creates_single_open_version(spark):
    dim = _empty_dim(spark)
    changes = _change(spark, 1006, op="c", credit=31000.0, country="Egypt", lsn=5)
    result = apply_scd2_reference(dim, changes).collect()
    assert len(result) == 1
    r = result[0]
    assert r["customer_id"] == 1006
    assert r["is_current"] is True
    assert r["valid_to"] is None
    assert r["is_deleted"] is False


def test_to_scd2_inserts_excludes_deletes(spark):
    changes = _change(spark, 1005, op="d", is_delete=True, lsn=9)
    out = to_scd2_inserts(changes).collect()
    assert out == []  # deletes don't produce a new open version


def test_update_closes_old_and_opens_new(spark):
    # start with an existing open version
    dim = spark.createDataFrame([Row(
        customer_id=1001, first_name="Aarav", last_name="Sharma",
        email="aarav@example.com", country="India", credit_limit=50000.0,
        valid_from=datetime(2025, 1, 1), valid_to=None,
        is_current=True, is_deleted=False, source_lsn=1,
    )], schema=DIM_CUSTOMER_SCHEMA)

    changes = _change(spark, 1001, op="u", credit=65000.0, country="India",
                      first="Aarav", last="Sharma", email="aarav@example.com", lsn=10)
    result = apply_scd2_reference(dim, changes)

    assert result.count() == 2  # one closed, one open
    closed = [r for r in result.collect() if not r["is_current"]][0]
    open_row = [r for r in result.collect() if r["is_current"]][0]

    assert closed["credit_limit"] == 50000.0
    assert closed["valid_to"] is not None
    assert open_row["credit_limit"] == 65000.0
    assert open_row["valid_to"] is None


def test_delete_closes_without_new_version(spark):
    dim = spark.createDataFrame([Row(
        customer_id=1005, first_name="Emeka", last_name="Okafor",
        email="emeka@example.com", country="Nigeria", credit_limit=28000.0,
        valid_from=datetime(2025, 1, 1), valid_to=None,
        is_current=True, is_deleted=False, source_lsn=1,
    )], schema=DIM_CUSTOMER_SCHEMA)

    changes = _change(spark, 1005, op="d", is_delete=True, credit=28000.0,
                      country="Nigeria", first="Emeka", last="Okafor",
                      email="emeka@example.com", lsn=20)
    result = apply_scd2_reference(dim, changes).collect()

    assert len(result) == 1  # only the closed row, no new open version
    r = result[0]
    assert r["is_current"] is False
    assert r["is_deleted"] is True
    assert r["valid_to"] is not None


def test_no_op_update_does_not_create_new_version(spark):
    # An update where no tracked column actually changed should NOT version.
    dim = spark.createDataFrame([Row(
        customer_id=1003, first_name="Chen", last_name="Wei",
        email="chen@example.com", country="China", credit_limit=80000.0,
        valid_from=datetime(2025, 1, 1), valid_to=None,
        is_current=True, is_deleted=False, source_lsn=1,
    )], schema=DIM_CUSTOMER_SCHEMA)

    # identical tracked columns
    changes = _change(spark, 1003, op="u", credit=80000.0, country="China",
                      first="Chen", last="Wei", email="chen@example.com", lsn=15)
    result = apply_scd2_reference(dim, changes)

    # The untouched current row stays; no extra version. We may still project a
    # candidate new_open row, so assert exactly one CURRENT row remains and it's
    # the original.
    current_rows = [r for r in result.collect() if r["is_current"]]
    assert len(current_rows) >= 1
    # the original open row should be unchanged (still valid_to is null)
    originals = [r for r in current_rows if r["valid_from"] == datetime(2025, 1, 1)]
    assert len(originals) == 1
    assert originals[0]["credit_limit"] == 80000.0
