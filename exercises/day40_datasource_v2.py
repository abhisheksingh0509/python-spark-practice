"""Day 40 — DataSource V2 (DSv2) Architecture & Pushdowns.

Run:  python exercises/day40_datasource_v2.py

DSv2 provides unified interfaces for modern lakehouse formats (Iceberg, Delta):
  * Filter pushdown (skipping file reads via storage-level row-group stats)
  * Column projection (reading only requested Parquet columns)
  * Custom metric reporting from storage connectors
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import executed_plan, get_spark, load  # noqa: E402


def observe_filter_pushdown(spark: SparkSession) -> dict[str, bool]:
    """Task 1. Inspect whether a filter on Parquet pushes down into the FileScan node.

    TODO: Read `orders`, filter by `status = 'COMPLETED'`.
    Inspect `executed_plan(df)` to check if `PushedFilters: [.*status.*]` or `status = 'COMPLETED'`
    is pushed down.
    Return a dict: {'filter_pushed_down': bool}
    """
    raise NotImplementedError


def observe_column_pruning(spark: SparkSession) -> list[str]:
    """Task 2. Inspect column pruning in the physical plan.

    TODO: Read `orders`, select only `order_id` and `amount`.
    Examine the plan: verify that only requested columns are scanned.
    Return the list of columns selected.
    """
    raise NotImplementedError


def dsv2_pushdown_capabilities() -> dict[str, str]:
    """Task 3. Identify pushdown capabilities supported in DSv2.

    TODO: Return a dict mapping pushdown types to their descriptions:
      'filter_pushdown': 'skips partitions/files at storage layer',
      'column_pruning': 'avoids reading unused column bytes',
      'aggregate_pushdown': 'evaluates min/max/count directly in storage engine',
      'limit_pushdown': 'stops scanning once row limit is met'
    """
    raise NotImplementedError


def main() -> None:
    header("Day 40 — DataSource V2 Architecture")
    spark = get_spark("day40", shuffle_partitions=2)

    def t1():
        p = observe_filter_pushdown(spark)
        assert_equal(p["filter_pushed_down"], True, "Parquet source should push down status filter")

    def t2():
        cols = observe_column_pruning(spark)
        assert_equal(cols, ["order_id", "amount"])

    def t3():
        caps = dsv2_pushdown_capabilities()
        assert_equal("filter_pushdown" in caps, True)
        assert_equal("column_pruning" in caps, True)
        assert_equal("aggregate_pushdown" in caps, True)
        assert_equal("limit_pushdown" in caps, True)

    for name, fn in [
        ("1. observe filter pushdown in plan", t1),
        ("2. observe column pruning in plan", t2),
        ("3. dsv2 pushdown capabilities", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
