"""Day 44 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import polars as pl  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import exercises.day44_capstone as ex  # noqa: E402
from src.spark_utils import load  # noqa: E402


def run_modern_spark43_pipeline(spark: SparkSession) -> tuple[DataFrame, pl.DataFrame]:
    orders = load(spark, "orders").limit(1000)

    # 1. Bronze
    bronze = (
        orders.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source", F.lit("lakehouse/orders"))
    )

    # 2. Silver
    silver = (
        bronze.filter(F.col("status").isNotNull())
        .filter(F.coalesce(F.col("amount"), F.lit(0.0)) >= 0)
        .dropDuplicates(["order_id"])
    )

    # 3. Gold
    gold = (
        silver.filter(F.col("status") == "COMPLETED")
        .groupBy("order_date")
        .agg(
            F.round(F.sum("amount"), 2).alias("revenue"),
            F.count("order_id").alias("order_count"),
        )
        .orderBy("order_date")
    )

    # 4. Zero-Copy export via Spark 4.0/4.3 toArrow()
    arrow_tbl = gold.toArrow()
    gold_polars = pl.from_arrow(arrow_tbl)

    return gold, gold_polars


ex.run_modern_spark43_pipeline = run_modern_spark43_pipeline

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Modern Spark 4.3 architecture connects:
    - Pure Python DataSources & ANSI JSON_TABLE for flexible ingestion
    - Native Arrow UDFs & UDTFs eliminating the Py4J serialization tax
    - Declarative Pipelines & Auto CDC (apply_changes) managing dimension history
    - Pipeline Shuffle accelerating multi-stage stage exchanges
    - Zero-copy toArrow() bridge enabling instant handoff to Polars & DuckDB
""")
