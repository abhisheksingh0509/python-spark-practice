"""Day 35 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb  # noqa: E402
import polars as pl  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import exercises.day35_zero_copy_interop as ex  # noqa: E402


def spark_aggregate_orders(orders: DataFrame) -> DataFrame:
    return (
        orders.filter(F.col("status") == "COMPLETED")
        .groupBy("order_date")
        .agg(
            F.count("order_id").alias("order_count"),
            F.round(F.sum("amount"), 2).alias("total_revenue"),
        )
        .orderBy("order_date")
    )


def polars_rolling_revenue(spark_summary: DataFrame) -> pl.DataFrame:
    # 1. Zero-copy export to PyArrow
    arrow_tbl = spark_summary.toArrow()
    # 2. Zero-copy handshake into Polars
    pl_df = pl.from_arrow(arrow_tbl)
    # 3. Vectorized Polars rolling computation
    return pl_df.with_columns(
        pl.col("total_revenue")
        .rolling_mean(window_size=3)
        .alias("rolling_avg_rev")
    )


def duckdb_olap_query_on_arrow(pl_df: pl.DataFrame) -> tuple[float, int]:
    # Pass Arrow memory pointers straight to DuckDB
    arrow_data = pl_df.to_arrow()
    con = duckdb.connect()
    con.register("daily_stats", arrow_data)
    res = con.execute("""
        SELECT
            ROUND(SUM(total_revenue), 2) AS tot_rev,
            COUNT(*) AS n_days
        FROM daily_stats
        WHERE rolling_avg_rev IS NOT NULL
    """).fetchone()
    return float(res[0]), int(res[1])


ex.spark_aggregate_orders = spark_aggregate_orders
ex.polars_rolling_revenue = polars_rolling_revenue
ex.duckdb_olap_query_on_arrow = duckdb_olap_query_on_arrow

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * In modern data stacks, Spark, Polars, and DuckDB are complementary, not mutually exclusive:
    1. Spark chews through massive distributed datasets on disk, joins them, and aggregates.
    2. Spark exports the aggregated result zero-copy via `df.toArrow()` to driver memory.
    3. Polars / DuckDB perform single-node vectorized calculations (rolling windows, ASOF joins)
       in milliseconds without intermediate Parquet disk writes.
  * The handshake: `df.toArrow() -> pl.from_arrow() -> duckdb.arrow()` operates on shared C memory!
""")
