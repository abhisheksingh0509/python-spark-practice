"""Day 08 — Catalyst, Tungsten, AQE, and reading plans like a tuner.

Run:  python exercises/day08_catalyst_plans.py

Today's skill: proving what the optimiser did, instead of hoping. Every task returns a
DataFrame whose *plan* is inspected.

Useful while you work:
    from src.spark_utils import explain, executed_plan
    explain(df)                 # formatted plan
    print(executed_plan(df))    # the raw string the checker greps
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, functions as F  # noqa: E402
from pyspark.sql.types import StringType  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import count_operator, executed_plan, get_spark, load  # noqa: E402


def column_pruned(events: DataFrame) -> DataFrame:
    """Task 1. Read `events` in a way that the scan's ReadSchema lists ONLY
    customer_id and event_type.

    events has 9 columns. Selecting 2 should mean 2 are read off disk — prove it.
    TODO
    """
    raise NotImplementedError


def pushed_down(events: DataFrame) -> DataFrame:
    """Task 2. Filter `events` to event_type = 'purchase' such that the plan shows the
    predicate under `PushedFilters` on the scan node.

    Columns: (event_id, customer_id, event_type).
    TODO
    """
    raise NotImplementedError


def udf_blocks_pushdown(events: DataFrame) -> DataFrame:
    """Task 3. Write the SAME filter as task 2, but express the comparison through a Python UDF
    so that Catalyst can NO LONGER push it into the scan.

    Return the same 3 columns. The checker asserts that PushedFilters is empty and that a
    BatchEvalPython (or ArrowEvalPython) node appears — the codegen boundary.
    This is the whole argument against Python UDFs, made visible in one plan.
    TODO: define a udf returning boolean and use it in .filter(...)
    """
    raise NotImplementedError


def aqe_coalesced(orders: DataFrame) -> DataFrame:
    """Task 4. Produce an aggregation whose configured shuffle partitions are 200 but whose
    ACTUAL output partition count is far smaller, because AQE coalesced them.

    Return revenue per (status, channel). The checker sets shuffle.partitions to 200 around
    your call and asserts the realised partition count is < 200.
    TODO
    """
    raise NotImplementedError


def broadcast_forced(items: DataFrame, products: DataFrame) -> DataFrame:
    """Task 5. Join order_items to products on product_id, guaranteeing a BROADCAST hash join
    even though the checker sets autoBroadcastJoinThreshold to -1.

    Columns, in this order: (product_id, category, quantity).
    Project the dimension down to the two columns you need before joining — that habit is what
    turns an un-broadcastable dimension into a broadcastable one in real jobs.
    TODO: a threshold of -1 disables the AUTOMATIC decision; an explicit hint is a separate
    mechanism and still applies.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 08 — Catalyst & plans")
    spark = get_spark("day08", shuffle_partitions=8)
    events, orders = load(spark, "events"), load(spark, "orders")
    products, items = load(spark, "products"), load(spark, "order_items")

    def read_schema(df: DataFrame) -> str:
        plan = executed_plan(df)
        return plan.split("ReadSchema:")[1].split("\n")[0] if "ReadSchema:" in plan else ""

    def pushed_filters(df: DataFrame) -> str:
        plan = executed_plan(df)
        return plan.split("PushedFilters:")[1].split("\n")[0] if "PushedFilters:" in plan else ""

    def t1():
        df = column_pruned(events)
        schema = read_schema(df)
        assert_equal(sorted(df.columns), ["customer_id", "event_type"], "columns")
        for col in ("session_id", "device", "event_ts"):
            assert_equal(col in schema, False, f"'{col}' must NOT appear in ReadSchema: {schema}")

    def t2():
        df = pushed_down(events)
        assert_equal("purchase" in pushed_filters(df), True,
                     f"expected the predicate in PushedFilters, got: {pushed_filters(df)}")

    def t3():
        df = udf_blocks_pushdown(events)
        plan = executed_plan(df)
        assert_equal("purchase" in pushed_filters(df), False,
                     "a Python UDF must prevent the predicate from reaching the scan")
        assert_equal("EvalPython" in plan, True, "expected a *EvalPython node (the codegen boundary)")

    def t4():
        spark.conf.set("spark.sql.shuffle.partitions", "200")
        try:
            n = aqe_coalesced(orders).rdd.getNumPartitions()
            assert_equal(n < 200, True, f"AQE should have coalesced 200 -> few, got {n}")
        finally:
            spark.conf.set("spark.sql.shuffle.partitions", "8")

    def t5():
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        try:
            df = broadcast_forced(items, products)
            plan = executed_plan(df)
            assert_equal(df.columns, ["product_id", "category", "quantity"], "columns")
            assert_equal("BroadcastHashJoin" in plan, True, "expected BroadcastHashJoin despite threshold -1")
            assert_equal(count_operator(df, "SortMergeJoin"), 0, "must not fall back to sort-merge")
        finally:
            spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10MB")

    for name, fn in [("1. column pruning", t1), ("2. predicate pushdown", t2),
                     ("3. UDF blocks pushdown", t3), ("4. AQE coalesce", t4),
                     ("5. forced broadcast hint", t5)]:
        check(name, fn)

    print("\nRecall: qa/week2.md Day 8 — Q2, Q3, Q4, Q5")
    spark.stop()


if __name__ == "__main__":
    main()
