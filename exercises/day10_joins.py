"""Day 10 — Joins: strategy, NULL keys, semi/anti, and row fan-out.

Run:  python exercises/day10_joins.py

Joins are where data quietly grows 6x or quietly shrinks 1%. Every task here is a defect you
will meet in production.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import count_operator, executed_plan, get_spark, load  # noqa: E402


def revenue_by_category(items: DataFrame, products: DataFrame) -> DataFrame:
    """Task 1. Revenue per category: (category, revenue) with
    revenue = SUM(quantity * unit_price * (1 - discount_pct)) taken from ORDER_ITEMS.

    Constraint: the plan must use a BroadcastHashJoin and contain ZERO SortMergeJoin.
    TODO: products has its own unit_price column — project the dimension down before joining,
    both to avoid AMBIGUOUS_REFERENCE and to keep it broadcastable.
    """
    raise NotImplementedError


def join_row_loss(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """Task 2. Quantify the silent loss an inner join causes. Return ONE row with columns
    (inner_rows, left_rows, lost_rows) where lost_rows = left_rows - inner_rows.

    `customers` is already filtered to the 2026-01-03 snapshot.
    TODO: this three-line check is the habit worth building — whenever you inner-join on a
    nullable key, know the number you are dropping.
    """
    raise NotImplementedError


def existence_checks(orders: DataFrame, items: DataFrame) -> DataFrame:
    """Task 3. Return ONE row (with_items, without_items):
        with_items    distinct orders that have at least one order_item
        without_items distinct orders that have none

    Constraint: use semi/anti joins, not an inner join + distinct — a semi join never
    duplicates left rows and stops at the first match.
    TODO
    """
    raise NotImplementedError


def fan_out_guard(orders: DataFrame, customers_all: DataFrame) -> DataFrame:
    """Task 4. `customers_all` contains ALL THREE snapshots, so joining it naively triples
    every order. Return the join without fan-out: (order_id, customer_id, city), one row per
    matched order.

    TODO: pick the snapshot deliberately (the latest), and be ready to explain that the general
    guard is "assert the dimension is unique on the join key BEFORE joining".
    """
    raise NotImplementedError


def unknown_member(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """Task 5. Dimensional-modelling answer to NULL keys: every order must get a city, with
    unmatched/NULL customers mapped to the literal 'UNKNOWN'.

    Return (order_id, city) with EXACTLY as many rows as `orders`, and no NULL city.
    TODO
    """
    raise NotImplementedError


def main() -> None:
    header("Day 10 — Joins")
    spark = get_spark("day10", shuffle_partitions=8)
    orders, items, products = load(spark, "orders"), load(spark, "order_items"), load(spark, "products")
    customers_all = load(spark, "customers")
    customers = customers_all.filter("snapshot_date = '2026-01-03'")

    def t1():
        df = revenue_by_category(items, products)
        assert_equal(sorted(df.columns), ["category", "revenue"], "columns")
        plan = executed_plan(df)
        assert_equal("BroadcastHashJoin" in plan, True, "expected a broadcast join for a 2k-row dimension")
        assert_equal(count_operator(df, "SortMergeJoin"), 0, "no sort-merge join expected")
        exp = {r["category"]: round(r["revenue"], 2) for r in
               items.join(products.select("product_id", "category"), "product_id")
               .groupBy("category")
               .agg(F.sum(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct"))).alias("revenue"))
               .collect()}
        assert_equal({r["category"]: round(r["revenue"], 2) for r in df.collect()}, exp)

    def t2():
        r = join_row_loss(orders, customers).first()
        exp_inner = orders.join(customers, "customer_id", "inner").count()
        exp_left = orders.join(customers, "customer_id", "left").count()
        assert_equal((r["inner_rows"], r["left_rows"], r["lost_rows"]),
                     (exp_inner, exp_left, exp_left - exp_inner))
        assert_equal(r["lost_rows"] > 0, True, "there ARE orders with a NULL customer_id — find them")

    def t3():
        r = existence_checks(orders, items).first()
        oid = orders.select("order_id").distinct()
        exp_with = oid.join(items.select("order_id").distinct(), "order_id", "left_semi").count()
        exp_without = oid.join(items.select("order_id").distinct(), "order_id", "left_anti").count()
        assert_equal((r["with_items"], r["without_items"]), (exp_with, exp_without))

    def t4():
        df = fan_out_guard(orders, customers_all)
        assert_equal(df.columns, ["order_id", "customer_id", "city"], "columns")
        matched = orders.join(customers, "customer_id", "inner").count()
        assert_equal(df.count(), matched, "row count must equal the single-snapshot join, not 3x it")

    def t5():
        df = unknown_member(orders, customers)
        assert_equal(df.columns, ["order_id", "city"], "columns")
        assert_equal(df.count(), orders.count(), "every order must survive")
        assert_equal(df.filter("city IS NULL").count(), 0, "no NULL cities")
        assert_equal(df.filter("city = 'UNKNOWN'").count() > 0, True, "unmatched rows get the UNKNOWN member")

    for name, fn in [("1. broadcast join", t1), ("2. quantify inner-join loss", t2),
                     ("3. semi / anti existence", t3), ("4. fan-out guard", t4),
                     ("5. UNKNOWN dimension member", t5)]:
        check(name, fn)

    print("\nRecall: qa/week2.md Day 10 — Q1, Q4, Q5, Q6")
    spark.stop()


if __name__ == "__main__":
    main()
