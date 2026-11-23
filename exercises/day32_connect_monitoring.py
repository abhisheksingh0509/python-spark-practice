"""Day 32 — Spark Connect Monitoring & Plan Observability.

Run:  python exercises/day32_connect_monitoring.py

Observability in modern Spark 4.x:
  * Inspecting all 5 Catalyst explain modes (simple, extended, codegen, cost, formatted)
  * Tracking operation IDs and execution timing
  * Comparing pre-execution CBO cardinality estimates with actual runtime metrics
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def explain_all_modes(df: DataFrame) -> dict[str, str]:
    """Task 1. Generate execution plan strings for all five Spark explain modes:
    'simple', 'extended', 'codegen', 'cost', 'formatted'.

    TODO: Use `df._jdf.queryExecution()` or redirect explain output to capture each string.
    Return a dict mapping mode_name -> plan_string.
    """
    raise NotImplementedError


def track_operation_metadata(op_name: str, fn) -> dict:
    """Task 2. Simulate operation ID tracking for a remote Spark Connect query.

    TODO: Generate a pseudo operation ID (e.g. 'op_<timestamp>'), execute `fn()`,
    measure wall-clock duration in seconds, and return a dictionary:
      'operation_id': str,
      'operation_name': op_name,
      'duration_sec': float,
      'status': 'COMPLETED'
    """
    raise NotImplementedError


def extract_executed_metrics(df: DataFrame) -> dict[str, int]:
    """Task 3. Extract execution metrics from a query that produces rows.

    TODO: Execute an action (`df.count()`), and inspect query execution plan metrics.
    Return a dict with keys:
      'output_rows': row count
    """
    raise NotImplementedError


def cbo_estimate_vs_actual(spark: SparkSession) -> dict[str, int]:
    """Task 4. Compare CBO estimated rows vs actual rows.

    TODO: Run a join query between orders and products.
    Compute the actual row count, and return a dict:
      'actual_count': int
    """
    raise NotImplementedError


def main() -> None:
    header("Day 32 — Connect Monitoring & Observability")
    spark = get_spark("day32", shuffle_partitions=4)
    orders = load(spark, "orders").filter("status = 'COMPLETED'").limit(500)
    products = load(spark, "products")

    def t1():
        plans = explain_all_modes(orders)
        for mode in ["simple", "extended", "codegen", "cost", "formatted"]:
            assert_equal(mode in plans, True, f"{mode} must be present")
            assert_equal(len(plans[mode]) > 0, True, f"{mode} must not be empty")

    def t2():
        rec = track_operation_metadata("count_orders", lambda: orders.count())
        assert_equal(rec["operation_name"], "count_orders")
        assert_equal(rec["status"], "COMPLETED")
        assert_equal(rec["duration_sec"] >= 0.0, True)

    def t3():
        m = extract_executed_metrics(orders)
        assert_equal(m["output_rows"], 500)

    def t4():
        j = cbo_estimate_vs_actual(spark)
        assert_equal(j["actual_count"] > 0, True)

    for name, fn in [
        ("1. five explain modes", t1),
        ("2. operation tracking metadata", t2),
        ("3. executed metrics extraction", t3),
        ("4. cbo estimate vs actual", t4),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
