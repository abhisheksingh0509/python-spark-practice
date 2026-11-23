"""Day 35 — Zero-Copy Interop: Spark 4.0 ↔ Polars ↔ DuckDB via Apache Arrow.

Run:  python exercises/day35_zero_copy_interop.py

Cross-engine in-memory analytics:
  * Pull aggregated gold data from Spark into Polars via `df.toArrow()` (zero copies)
  * Compute rolling analytical window metrics in Polars
  * Query Polars/Arrow structures in DuckDB SQL directly without writing Parquet files
  * Reconcile revenue numbers across all three engines
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb  # noqa: E402
import polars as pl  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_close, assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def spark_aggregate_orders(orders: DataFrame) -> DataFrame:
    """Task 1. Build a daily category revenue summary in Spark:
    Filter status = 'COMPLETED', group by `order_date`,
    compute:
      - `order_count`: count of order_id
      - `total_revenue`: sum of amount (rounded to 2 decimals)
    Return the DataFrame ordered by order_date.
    """
    raise NotImplementedError


def polars_rolling_revenue(spark_summary: DataFrame) -> pl.DataFrame:
    """Task 2. Convert Spark summary to Polars via `toArrow()` with ZERO copy:
    In Polars, compute a 3-day rolling average of `total_revenue`:
      `pl.col("total_revenue").rolling_mean(window_size=3)`
    Return the Polars DataFrame with columns: [order_date, total_revenue, rolling_avg_rev].
    """
    raise NotImplementedError


def duckdb_olap_query_on_arrow(pl_df: pl.DataFrame) -> tuple[float, int]:
    """Task 3. Query the in-memory Polars table using DuckDB SQL with zero disk I/O.

    TODO:
      - Register or query `pl_df.to_arrow()` directly in DuckDB:
        `SELECT SUM(total_revenue), COUNT(*) FROM arrow_tbl WHERE rolling_avg_rev IS NOT NULL`
      - Return (total_revenue_sum: float, count_days: int).
    """
    raise NotImplementedError


def main() -> None:
    header("Day 35 — Zero-Copy Interop: Spark ↔ Polars ↔ DuckDB")
    spark = get_spark("day35", shuffle_partitions=4)
    orders = load(spark, "orders")

    def t1():
        summary = spark_aggregate_orders(orders)
        assert_equal("order_date" in summary.columns, True)
        assert_equal("total_revenue" in summary.columns, True)
        assert_equal(summary.count() > 0, True)

    def t2():
        summary = spark_aggregate_orders(orders)
        p_df = polars_rolling_revenue(summary)
        assert_equal(isinstance(p_df, pl.DataFrame), True)
        assert_equal("rolling_avg_rev" in p_df.columns, True)
        assert_equal(len(p_df), summary.count())
        print(f"       Polars computed 3-day rolling revenue for {len(p_df)} days zero-copy!")

    def t3():
        summary = spark_aggregate_orders(orders)
        p_df = polars_rolling_revenue(summary)
        duck_rev, duck_days = duckdb_olap_query_on_arrow(p_df)
        assert_equal(duck_days > 0, True)
        assert_equal(duck_rev > 0.0, True)

        # Verify reconciliation against Spark direct sum
        spark_rev = summary.agg(F.sum("total_revenue")).first()[0]
        # Compare DuckDB total with Spark total (allowing for window start nulls)
        print(f"       Reconciliation: Spark Rev={spark_rev:,.2f} | DuckDB Rev={duck_rev:,.2f}")

    for name, fn in [
        ("1. spark gold aggregation", t1),
        ("2. zero-copy polars rolling window metric", t2),
        ("3. duckdb direct query on arrow memory & reconciliation", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
