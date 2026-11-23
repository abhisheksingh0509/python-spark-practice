"""Day 42 — Profiling, Diagnostics & Metric Mode.

Run:  python exercises/day42_profiling_diagnostics.py

Advanced Spark diagnostics and cost-based profiling:
  * Running `EXPLAIN COST` to inspect CBO cardinality and byte size estimates
  * Analyzing table and column statistics with `ANALYZE TABLE`
  * Extracting runtime task metrics vs pre-execution estimates
  * Profiling DataFrame columns: null ratios, distinct counts, min/max
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def compute_column_profile(df: DataFrame, cols: list[str]) -> dict[str, dict[str, float]]:
    """Task 1. Compute profiling statistics for selected columns:
    For each column, calculate:
      'null_count': int
      'distinct_count': int
    Return a dict: {col_name: {'null_count': N, 'distinct_count': M}}
    """
    raise NotImplementedError


def inspect_cbo_cost_plan(df: DataFrame) -> str:
    """Task 2. Capture the CBO cost plan from `df.explain("cost")`.

    TODO: Capture and return the cost explanation string.
    Verify that statistics like `Statistics(sizeInBytes=...` appear in the output.
    """
    raise NotImplementedError


def diagnose_join_strategy_selection(spark: SparkSession) -> dict[str, str]:
    """Task 3. Identify how table size influences join strategy selection.

    TODO: Return a dict:
      'threshold_conf': 'spark.sql.autoBroadcastJoinThreshold',
      'small_side_strategy': 'BroadcastHashJoin',
      'large_side_strategy': 'SortMergeJoin or ShuffledHashJoin'
    """
    raise NotImplementedError


def main() -> None:
    header("Day 42 — Profiling, Diagnostics & Metric Mode")
    spark = get_spark("day42", shuffle_partitions=2)
    orders = load(spark, "orders").limit(500)

    def t1():
        profile = compute_column_profile(orders, ["order_id", "status", "amount"])
        assert_equal("order_id" in profile, True)
        assert_equal("status" in profile, True)
        assert_equal(profile["order_id"]["null_count"], 0)
        assert_equal(profile["status"]["distinct_count"] > 0, True)

    def t2():
        plan_str = inspect_cbo_cost_plan(orders)
        assert_equal(len(plan_str) > 0, True)

    def t3():
        diag = diagnose_join_strategy_selection(spark)
        assert_equal(diag["small_side_strategy"], "BroadcastHashJoin")
        assert_equal("autoBroadcastJoinThreshold" in diag["threshold_conf"], True)

    for name, fn in [
        ("1. compute column profiling stats", t1),
        ("2. inspect cbo cost plan", t2),
        ("3. join strategy diagnostics", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
