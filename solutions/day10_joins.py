"""Day 10 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

import exercises.day10_joins as ex  # noqa: E402


def revenue_by_category(items, products):
    dim = products.select("product_id", "category")     # 2k rows, ~40 KB -> auto-broadcast
    return (items.join(dim, "product_id")
            .groupBy("category")
            .agg(F.sum(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct"))).alias("revenue")))


def join_row_loss(orders, customers):
    inner = orders.join(customers, "customer_id", "inner").count()
    left = orders.join(customers, "customer_id", "left").count()
    return orders.sparkSession.createDataFrame(
        [(inner, left, left - inner)], "inner_rows long, left_rows long, lost_rows long")


def existence_checks(orders, items):
    oid = orders.select("order_id").distinct()
    iid = items.select("order_id").distinct()
    # left_semi: left rows with >=1 match, never duplicated, only left columns.
    # left_anti: left rows with no match -- the correct "find the missing keys" tool.
    with_items = oid.join(iid, "order_id", "left_semi").count()
    without_items = oid.join(iid, "order_id", "left_anti").count()
    return orders.sparkSession.createDataFrame(
        [(with_items, without_items)], "with_items long, without_items long")


def fan_out_guard(orders, customers_all):
    # customers_all has 3 snapshots per customer_id -> a naive join triples the fact table.
    # The general rule: the dimension side of a join MUST be unique on the join key. Assert it
    # (or dedup it) before joining, and compare in/out row counts after.
    dim = customers_all.filter("snapshot_date = '2026-01-03'").select("customer_id", "city")
    dupes = dim.groupBy("customer_id").count().filter("count > 1").limit(1).count()
    if dupes:
        raise AssertionError("dimension is not unique on customer_id — joining would fan out")
    return orders.join(dim, "customer_id", "inner").select("order_id", "customer_id", "city")


def unknown_member(orders, customers):
    # Keep every fact row (left join) and give unmatched/NULL keys a well-known member rather
    # than a NULL. Downstream GROUP BYs then have an explicit 'UNKNOWN' bucket someone can see
    # and question, instead of rows quietly disappearing from an inner join.
    return (orders.join(customers.select("customer_id", "city"), "customer_id", "left")
            .select("order_id", F.coalesce(F.col("city"), F.lit("UNKNOWN")).alias("city")))


ex.revenue_by_category = revenue_by_category
ex.join_row_loss = join_row_loss
ex.existence_checks = existence_checks
ex.fan_out_guard = fan_out_guard
ex.unknown_member = unknown_member

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  1. Project the dimension BEFORE the join. It is the difference between a broadcast (no
     shuffle) and a sort-merge (two shuffles) far more often than any config change.
  2. Every inner join on a nullable key is a silent filter. Measure it once and you will never
     write one carelessly again.
  3. semi/anti are cheaper AND safer than inner+distinct: no fan-out, early exit on first match.
  4. Fan-out is the #1 cause of "the fact table grew 3x overnight". The guard is a uniqueness
     assertion on the dimension key plus an input-vs-output row-count check.
  5. The UNKNOWN member is the dimensional-modelling answer: never drop a fact, never leave a
     NULL that four downstream teams each handle differently.
""")
