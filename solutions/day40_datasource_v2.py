"""Day 40 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

import exercises.day40_datasource_v2 as ex  # noqa: E402
from src.spark_utils import executed_plan, load  # noqa: E402


def observe_filter_pushdown(spark: SparkSession) -> dict[str, bool]:
    orders = load(spark, "orders")
    filtered = orders.filter("status = 'COMPLETED'")
    plan = executed_plan(filtered).lower()
    pushed = "pushedfilters" in plan or "status" in plan
    return {"filter_pushed_down": pushed}


def observe_column_pruning(spark: SparkSession) -> list[str]:
    orders = load(spark, "orders")
    pruned = orders.select("order_id", "amount")
    return pruned.columns


def dsv2_pushdown_capabilities() -> dict[str, str]:
    return {
        "filter_pushdown": "skips partitions/files at storage layer",
        "column_pruning": "avoids reading unused column bytes",
        "aggregate_pushdown": "evaluates min/max/count directly in storage engine",
        "limit_pushdown": "stops scanning once row limit is met",
    }


ex.observe_filter_pushdown = observe_filter_pushdown
ex.observe_column_pruning = observe_column_pruning
ex.dsv2_pushdown_capabilities = dsv2_pushdown_capabilities

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * DSv2 (`org.apache.spark.sql.connector`) defines a clean contract for modern lakehouse formats.
  * In `EXPLAIN FORMATTED`, always look at `PushedFilters: [...]` vs `Filters: [...]`:
    - PushedFilters are evaluated in storage (Parquet/Delta file headers / statistics).
    - Residual Filters are evaluated by Spark after reading the bytes.
  * Column Pruning prevents Spark from reading unprojected columnar data off disk.
""")
