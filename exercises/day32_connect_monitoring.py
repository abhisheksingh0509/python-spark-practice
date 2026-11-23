"""Day 32 — Spark Connect Monitoring, CBO Cost Plans & Runtime Metrics.

Run:  python exercises/day32_connect_monitoring.py

Observability in modern Spark:
  * Extracting Cost-Based Optimizer (CBO) estimated row counts & byte sizes
  * Comparing pre-execution CBO estimates against actual post-execution task metrics
  * Diagnosing estimation drift caused by skew (e.g. customer 'C0000007' in events)
  * Tracking query execution duration and row throughput
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_close, assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def compute_table_stats(spark: SparkSession, table_name: str) -> None:
    """Task 1. Compute table and column statistics for CBO.

    TODO: In Spark SQL, execute:
      `ANALYZE TABLE <table_name> COMPUTE STATISTICS FOR ALL COLUMNS`
    This populates the catalog with row counts, null counts, distinct counts, and histograms.
    """
    raise NotImplementedError


def extract_cbo_plan_estimates(df: DataFrame) -> dict[str, int]:
    """Task 2. Extract CBO's pre-execution row count and sizeInBytes estimates.

    TODO: Inspect `df._jdf.queryExecution().optimizedPlan().stats()`
    or parse `df._jdf.queryExecution().stringWithStats()`.
    Return a dict:
      'estimated_rows': estimated row count (int)
      'estimated_bytes': estimated size in bytes (int)
    """
    raise NotImplementedError


def measure_execution_vs_estimate(df: DataFrame) -> dict[str, float]:
    """Task 3. Execute the query and compare actual output rows against estimated rows.

    TODO:
      - Call `df.count()` and record the wall-clock execution time.
      - Extract estimated rows from `extract_cbo_plan_estimates(df)`.
      - Calculate estimation error ratio: abs(actual - estimated) / actual.
    Return a dict:
      'actual_rows': int
      'estimated_rows': int
      'error_ratio': float
      'elapsed_sec': float
    """
    raise NotImplementedError


def detect_skew_estimation_gap(spark: SparkSession) -> dict[str, float]:
    """Task 4. Demonstrate how data skew breaks CBO cardinality estimates.

    The `events` table has 40% of rows concentrated on `customer_id = 'C0000007'`.
    CBO assumes uniform key distribution by default.
    TODO:
      - Query `events.filter("customer_id = 'C0000007'")`.
      - Compute actual rows vs CBO estimated rows.
      - Return dict: {'actual': int, 'estimated': int, 'skew_ratio': float (actual / estimated)}
    Observe that actual rows are far higher than CBO predicted!
    """
    raise NotImplementedError


def main() -> None:
    header("Day 32 — Monitoring, CBO Cost Plans & Runtime Metrics")
    spark = get_spark("day32", shuffle_partitions=4)

    # Register temporary views
    orders = load(spark, "orders")
    orders.createOrReplaceTempView("orders")
    events = load(spark, "events")
    events.createOrReplaceTempView("events")

    def t1():
        compute_table_stats(spark, "orders")
        # Verify stats exist in the catalog
        desc = spark.sql("DESCRIBE EXTENDED orders").filter("col_name = 'Statistics'").collect()
        assert_equal(len(desc) > 0, True, "Statistics row must exist in DESCRIBE EXTENDED")
        print(f"       Catalog stats populated: {desc[0]['data_type']}")

    def t2():
        q = orders.filter("status = 'COMPLETED'").select("order_id", "amount")
        est = extract_cbo_plan_estimates(q)
        assert_equal(est["estimated_rows"] > 0, True)
        assert_equal(est["estimated_bytes"] > 0, True)
        print(f"       CBO Estimates: {est['estimated_rows']:,} rows, {est['estimated_bytes']:,} bytes")

    def t3():
        q = orders.filter("status = 'COMPLETED' AND amount > 200")
        res = measure_execution_vs_estimate(q)
        assert_equal(res["actual_rows"] > 0, True)
        assert_equal(res["elapsed_sec"] > 0.0, True)
        print(f"       Actual: {res['actual_rows']:,} rows | CBO Estimated: {res['estimated_rows']:,} rows | Error: {res['error_ratio']*100:.1f}%")

    def t4():
        gap = detect_skew_estimation_gap(spark)
        assert_equal(gap["actual"] > 100_000, True, "heavy key has ~400k events")
        assert_equal(gap["skew_ratio"] > 1.5, True, "actual rows must exceed uniform CBO estimate")
        print(f"       Skew Gap: Actual {gap['actual']:,} vs CBO {gap['estimated']:,} (ratio: {gap['skew_ratio']:.1f}x)")

    for name, fn in [
        ("1. compute catalog column statistics", t1),
        ("2. extract cbo plan cardinality estimates", t2),
        ("3. compare pre-execution estimate vs runtime reality", t3),
        ("4. detect skew estimation gap on heavy key", t4),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
