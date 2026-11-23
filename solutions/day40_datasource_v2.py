"""Day 40 — solutions."""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import exercises.day40_datasource_v2 as ex  # noqa: E402
from src.spark_utils import executed_plan, load  # noqa: E402


def measure_partition_pruning(spark: SparkSession) -> dict[str, float]:
    orders = load(spark, "orders")

    # Pruned scan: only 1 partition folder read
    t0 = time.perf_counter()
    _ = orders.filter("order_date = '2026-01-05'").count()
    pruned_ms = (time.perf_counter() - t0) * 1000

    # Unpruned scan: all 14 date partition folders read
    t1 = time.perf_counter()
    _ = orders.filter("status = 'COMPLETED'").count()
    unpruned_ms = (time.perf_counter() - t1) * 1000

    speedup = unpruned_ms / pruned_ms if pruned_ms else 1.0

    return {
        "pruned_ms": pruned_ms,
        "unpruned_ms": unpruned_ms,
        "speedup": speedup,
    }


def inspect_pushed_vs_residual_filters(orders: DataFrame) -> dict[str, bool]:
    # 1. Bare column filter
    df1 = orders.filter("status = 'COMPLETED'")
    plan1 = executed_plan(df1).lower()
    pushed1 = "pushedfilters" in plan1 and "status" in plan1

    # 2. Wrapped expression filter
    df2 = orders.filter(F.lower(F.col("status")) == "completed")
    plan2 = executed_plan(df2).lower()
    # Check if lower(status) is in PushedFilters
    pushed2 = "pushedfilters: [.*lower.*]" in plan2 or "pushedfilters: [.*status.*]" in plan2

    return {
        "bare_filter_pushed": pushed1,
        "wrapped_expression_pushed": pushed2,
    }


def benchmark_disabled_filter_pushdown(spark: SparkSession) -> dict[str, float]:
    orders = load(spark, "orders")

    spark.conf.set("spark.sql.parquet.filterPushdown", "true")
    t0 = time.perf_counter()
    _ = orders.filter("amount > 500.0").count()
    on_ms = (time.perf_counter() - t0) * 1000

    spark.conf.set("spark.sql.parquet.filterPushdown", "false")
    t1 = time.perf_counter()
    _ = orders.filter("amount > 500.0").count()
    off_ms = (time.perf_counter() - t1) * 1000

    spark.conf.set("spark.sql.parquet.filterPushdown", "true")  # restore default

    return {
        "pushdown_enabled_ms": on_ms,
        "pushdown_disabled_ms": off_ms,
    }


ex.measure_partition_pruning = measure_partition_pruning
ex.inspect_pushed_vs_residual_filters = inspect_pushed_vs_residual_filters
ex.benchmark_disabled_filter_pushdown = benchmark_disabled_filter_pushdown

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Partition Pruning happens during directory scanning before reading file data:
    `order_date = '2026-01-05'` causes Spark to inspect only that sub-folder, skipping all other files!
  * Predicate Pushdown happens at the Parquet reader level:
    Parquet file footers store min/max statistics for each column per row group. If your query filters
    `amount > 500`, row groups where max(amount) <= 500 are skipped without decompression.
  * Writing `F.lower(status) == 'completed'` destroys pushdown! Storage engines cannot evaluate
    custom Python or complex SQL functions, forcing Spark to decompress every row group off disk.
""")
