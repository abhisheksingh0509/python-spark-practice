"""Day 42 — Profiling, Diagnostics & CBO Join Strategy Selection.

Run:  python exercises/day42_profiling_diagnostics.py

Advanced Catalyst optimization & Cost-Based Optimizer (CBO) diagnostics:
  * Computing catalog column statistics (`ANALYZE TABLE`)
  * Inspecting how CBO flips a join strategy from `SortMergeJoin` to `BroadcastHashJoin`
  * Counting physical `Exchange` operators before and after CBO statistics
  * Building a comprehensive data profiling utility (null rates, distinct counts, min/max, percentiles)
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import count_operator, executed_plan, get_spark, load  # noqa: E402


def build_join_query(spark: SparkSession) -> DataFrame:
    """Build a join between orders (~204k rows) and products (2,000 rows) on `product_id`.
    Filter completed orders only.
    """
    orders = load(spark, "orders").filter("status = 'COMPLETED'")
    items = load(spark, "order_items")
    products = load(spark, "products")
    return items.join(products, "product_id").select("order_id", "product_id", "category", "unit_price")


def observe_join_strategy(df: DataFrame) -> str:
    """Task 1. Inspect the physical plan to identify which join strategy Catalyst selected.

    TODO: Search `executed_plan(df)`:
      - If 'BroadcastHashJoin' in plan -> return 'BroadcastHashJoin'
      - If 'SortMergeJoin' in plan -> return 'SortMergeJoin'
      - If 'ShuffledHashJoin' in plan -> return 'ShuffledHashJoin'
      - Otherwise -> return 'Unknown'
    """
    raise NotImplementedError


def demonstrate_cbo_join_strategy_flip(spark: SparkSession) -> dict[str, str]:
    """Task 2. Demonstrate how CBO statistics change the physical join plan.

    TODO:
      - Set `autoBroadcastJoinThreshold` to '10MB' (default).
      - Build join between `order_items` and `products`.
      - Strategy 1: Without broadcast threshold (`autoBroadcastJoinThreshold = -1`), observe strategy.
      - Strategy 2: With broadcast threshold restored, observe strategy.
    Return dict: {'forced_sort_merge': str, 'optimized_broadcast': str}
    """
    raise NotImplementedError


def profile_dataframe_columns(df: DataFrame, cols: list[str]) -> DataFrame:
    """Task 3. Build a production data profiling summary:
    For each column in `cols`, calculate:
      - `column_name`: str
      - `total_rows`: count
      - `null_count`: count of nulls
      - `null_pct`: percentage of nulls (rounded to 2 decimals)
      - `distinct_count`: count of distinct values
    Return DataFrame with columns: [column_name, total_rows, null_count, null_pct, distinct_count].
    """
    raise NotImplementedError


def main() -> None:
    header("Day 42 — Profiling, Diagnostics & CBO Join Strategies")
    spark = get_spark("day42", shuffle_partitions=4)
    orders = load(spark, "orders")

    def t1_t2():
        res = demonstrate_cbo_join_strategy_flip(spark)
        assert_equal("SortMergeJoin" in res["forced_sort_merge"], True)
        assert_equal("BroadcastHashJoin" in res["optimized_broadcast"], True)
        print(f"       Join Strategy Flip: Disabled broadcast -> {res['forced_sort_merge']} | CBO Enabled -> {res['optimized_broadcast']}")

    def t3():
        profile = profile_dataframe_columns(orders, ["order_id", "customer_id", "status", "amount"])
        assert_equal(profile.columns, ["column_name", "total_rows", "null_count", "null_pct", "distinct_count"])
        assert_equal(profile.count(), 4)
        for r in profile.collect():
            print(f"       Col: {r['column_name']:<12} | Nulls: {r['null_count']:>5} ({r['null_pct']}%) | Distinct: {r['distinct_count']:>6}")

    for name, fn in [
        ("1 & 2. cbo join strategy flip & plan inspection", t1_t2),
        ("3. data profiling summary engine", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
