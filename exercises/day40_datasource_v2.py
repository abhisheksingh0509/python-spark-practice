"""Day 40 — DataSource V2 (DSv2): Storage Pushdowns & Partition Pruning.

Run:  python exercises/day40_datasource_v2.py

DSv2 storage optimization on partitioned Parquet:
  * Partition pruning: scanning only requested partition folders (e.g. `order_date = '2026-01-05'`)
  * Predicate pushdown: evaluating row-group filters in Parquet headers vs residual post-scan filters
  * Anti-patterns that break predicate pushdown (e.g. `F.lower(status) == 'completed'`)
  * Measuring file scan latency when pushdown succeeds vs when it fails
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import executed_plan, get_spark, load  # noqa: E402


def measure_partition_pruning(spark: SparkSession) -> dict[str, float]:
    """Task 1. Measure partition pruning on the partitioned `orders` table (~204k rows).

    TODO:
      - Query A (pruned): `orders.filter("order_date = '2026-01-05'")` — reads 1 date folder.
      - Query B (unpruned scan): `orders.filter("status = 'COMPLETED'")` — scans all 14 date folders.
    Measure wall-clock time in ms for `.count()` on both.
    Return dict: {'pruned_ms': float, 'unpruned_ms': float, 'speedup': float}
    """
    raise NotImplementedError


def inspect_pushed_vs_residual_filters(orders: DataFrame) -> dict[str, bool]:
    """Task 2. Compare pushdown behavior between a bare column filter vs a wrapped expression.

    TODO:
      - Filter 1 (clean): `orders.filter("status = 'COMPLETED'")`
      - Filter 2 (wrapped): `orders.filter(F.lower(F.col("status")) == 'completed')`
    Inspect the `executed_plan` of both queries:
      - Filter 1 pushes down into `PushedFilters: [.*status.*]`.
      - Filter 2 CANNOT be pushed down to Parquet metadata; it becomes a residual Filter.
    Return dict: {'bare_filter_pushed': bool, 'wrapped_expression_pushed': bool}
    """
    raise NotImplementedError


def benchmark_disabled_filter_pushdown(spark: SparkSession) -> dict[str, float]:
    """Task 3. Benchmark query execution with Parquet filter pushdown enabled vs disabled.

    TODO:
      - Query: `orders.filter("amount > 500.0").count()`
      - Run with `spark.conf.set("spark.sql.parquet.filterPushdown", "true")`
      - Run with `spark.conf.set("spark.sql.parquet.filterPushdown", "false")`
    Return dict: {'pushdown_enabled_ms': float, 'pushdown_disabled_ms': float}
    """
    raise NotImplementedError


def main() -> None:
    header("Day 40 — DataSource V2: Pushdowns & Partition Pruning")
    spark = get_spark("day40", shuffle_partitions=4)
    orders = load(spark, "orders")

    def t1():
        res = measure_partition_pruning(spark)
        assert_equal(res["pruned_ms"] > 0, True)
        assert_equal(res["unpruned_ms"] > 0, True)
        print(f"       Partition Pruning: Pruned={res['pruned_ms']:.1f}ms | Unpruned={res['unpruned_ms']:.1f}ms ({res['speedup']:.1f}x speedup)")

    def t2():
        info = inspect_pushed_vs_residual_filters(orders)
        assert_equal(info["bare_filter_pushed"], True, "Bare column equality must push down to Parquet row groups")
        assert_equal(info["wrapped_expression_pushed"], False, "Function expression lower(status) cannot push down to storage")
        print("       Verified: Bare column pushed down; wrapped function lower() became residual post-scan filter.")

    def t3():
        b = benchmark_disabled_filter_pushdown(spark)
        assert_equal(b["pushdown_enabled_ms"] > 0, True)
        assert_equal(b["pushdown_disabled_ms"] > 0, True)
        print(f"       Filter Pushdown Enabled: {b['pushdown_enabled_ms']:.1f}ms | Disabled: {b['pushdown_disabled_ms']:.1f}ms")

    for name, fn in [
        ("1. measure partition pruning on partitioned table", t1),
        ("2. inspect pushed vs residual filters", t2),
        ("3. benchmark enabled vs disabled parquet filter pushdown", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
