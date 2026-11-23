"""Day 33 — Project Feather: Small-Data and Single-Node Acceleration.

Run:  python exercises/day33_project_feather.py

Project Feather targets small-data / single-node Spark execution:
  * Eliminates Catalyst multi-pass analysis loops
  * Bypasses distributed shuffle exchanges for single-partition workloads
  * Arrow-native caching
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import count_operator, get_spark  # noqa: E402


def measure_small_query_latency(spark: SparkSession, n_rows: int = 100) -> float:
    """Task 1. Measure the latency of creating and aggregating a small in-memory DataFrame.

    TODO: Create a small DataFrame from `range(n_rows)`, apply `.filter("id % 2 == 0").count()`.
    Measure and return the wall-clock execution time in seconds.
    """
    raise NotImplementedError


def verify_single_partition_plan(df: DataFrame) -> bool:
    """Task 2. Verify that a coalesced single-partition DataFrame avoids Exchange operators.

    TODO: When a DataFrame has 1 partition, check if `Exchange` (shuffle) appears in its
    physical plan. Return True if Exchange count == 0, False otherwise.
    """
    raise NotImplementedError


def arrow_cache_concept() -> dict[str, str]:
    """Task 3. Feather Arrow-native cache architecture.

    TODO: Return a dict defining the characteristics of Project Feather's cache format:
      'memory_format': 'Arrow',
      'zero_copy_python_read': 'true',
      'serde_overhead': 'minimal'
    """
    raise NotImplementedError


def benchmark_planning_vs_execution(spark: SparkSession) -> dict[str, float]:
    """Task 4. Measure planning time vs execution time for a small DataFrame.

    TODO: Construct a 10-step transformation chain (e.g. 10 `.filter()` calls).
    Measure time to call `df.explain()` (planning) vs `df.count()` (execution).
    Return a dict:
      'planning_sec': float,
      'execution_sec': float
    """
    raise NotImplementedError


def main() -> None:
    header("Day 33 — Project Feather")
    spark = get_spark("day33", shuffle_partitions=1)

    def t1():
        elapsed = measure_small_query_latency(spark, 100)
        assert_equal(elapsed >= 0.0, True)
        print(f"       100 rows count latency: {elapsed * 1000:.1f}ms")

    def t2():
        df = spark.range(100).coalesce(1).filter("id > 10")
        no_exchange = verify_single_partition_plan(df)
        assert_equal(no_exchange, True, "coalesced single partition should have 0 exchanges")

    def t3():
        c = arrow_cache_concept()
        assert_equal(c["memory_format"], "Arrow")
        assert_equal(c["zero_copy_python_read"], "true")

    def t4():
        b = benchmark_planning_vs_execution(spark)
        assert_equal(b["planning_sec"] >= 0.0, True)
        assert_equal(b["execution_sec"] >= 0.0, True)
        print(f"       planning: {b['planning_sec']*1000:.1f}ms, execution: {b['execution_sec']*1000:.1f}ms")

    for name, fn in [
        ("1. small query latency", t1),
        ("2. single partition plan verification", t2),
        ("3. arrow cache concept", t3),
        ("4. planning vs execution time", t4),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
