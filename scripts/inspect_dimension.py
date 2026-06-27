#!/usr/bin/env python3
"""
inspect_dimension.py

Reads the SCD2 Delta dimension table and prints its full version history,
ordered by customer and validity window. Use this after running the change
simulation to verify history was captured correctly.

Run via: make inspect
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    dim_path = os.environ.get("DIM_TABLE_PATH", "/data/delta/dim_customer")

    spark = (
        SparkSession.builder
        .appName("inspect-dimension")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.format("delta").load(dim_path)

    print("\n=== Full SCD2 dimension history ===")
    (
        df.orderBy("customer_id", "valid_from")
        .select(
            "customer_id", "first_name", "country", "credit_limit",
            "valid_from", "valid_to", "is_current", "is_deleted",
        )
        .show(100, truncate=False)
    )

    print("=== Current view (is_current = true, not deleted) ===")
    (
        df.filter((F.col("is_current") == True) & (F.col("is_deleted") == False))  # noqa: E712
        .orderBy("customer_id")
        .select("customer_id", "first_name", "country", "credit_limit", "valid_from")
        .show(100, truncate=False)
    )

    total = df.count()
    current = df.filter(F.col("is_current") == True).count()  # noqa: E712
    print(f"Total versions: {total} | Current versions: {current}")


if __name__ == "__main__":
    main()
