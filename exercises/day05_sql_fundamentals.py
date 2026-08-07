"""Day 05 — SQL fundamentals against the real dataset.

Run:  python exercises/day05_sql_fundamentals.py

You write SQL strings; the checker runs them and compares against an independently computed
reference, so there are no magic numbers to reverse-engineer — if your logic is right, it passes.

Tables registered as views: customers, products, orders, order_items, events
Reminders about this data:
  * orders contains ~2% duplicate order_id (same id, later updated_at)
  * ~1% of orders have customer_id IS NULL
  * ~0.5% of orders have amount IS NULL
  * ~0.5% of order_items reference an order_id that does not exist
  * customers has 3 snapshot_date values; the latest is 2026-01-03
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, register_views  # noqa: E402

# ---------------------------------------------------------------------------------------
# Write your SQL here. Each must return exactly the columns named in the comment.
# ---------------------------------------------------------------------------------------

Q1_REVENUE_BY_STATUS = """
-- Task 1. Columns: status, order_count, revenue
-- Revenue = SUM(amount). Do NOT deduplicate yet. Note what NULL amounts do to COUNT vs SUM.
-- TODO
"""

Q2_COMPLETED_BY_CHANNEL = """
-- Task 2. Columns: channel, order_count
-- COMPLETED orders only, on 2026-01-05 only. Use a WHERE, not a HAVING.
-- TODO
"""

Q3_ORDERS_WITHOUT_ITEMS = """
-- Task 3. Columns: missing_orders
-- Count DISTINCT order_id values in `orders` that have NO matching row in order_items.
-- Use NOT EXISTS or a LEFT ANTI JOIN. Do NOT use NOT IN.
-- TODO
"""

Q4_ORPHAN_ITEMS = """
-- Task 4. Columns: orphan_items
-- Count rows in order_items whose order_id does not exist in orders (referential integrity).
-- TODO
"""

Q5_NULL_CUSTOMER_LOSS = """
-- Task 5. Columns: inner_rows, left_rows
-- One row. inner_rows = row count of orders INNER JOIN customers (latest snapshot) on customer_id.
-- left_rows  = row count of the same join as a LEFT JOIN.
-- The gap is the silent data loss a NULL/unmatched key causes. Latest snapshot = 2026-01-03.
-- TODO
"""

Q6_DEDUPED_REVENUE = """
-- Task 6. Columns: order_count, revenue
-- Deduplicate orders on order_id keeping the row with the greatest updated_at
-- (tie-break on status ASC so the result is deterministic), then COMPLETED only,
-- treat NULL amount as 0, and return the count and total.
-- TODO
"""

Q7_SEGMENT_HAVING = """
-- Task 7. Columns: segment, customers, revenue
-- Join deduped COMPLETED orders to the latest customer snapshot, group by segment,
-- and keep only segments with revenue > 1000000. customers = COUNT(DISTINCT customer_id).
-- TODO
"""


def main() -> None:
    header("Day 05 — SQL fundamentals")
    spark = get_spark("day05")
    t = register_views(spark)
    orders, items, customers = t["orders"], t["order_items"], t["customers"]

    latest = customers.filter(F.col("snapshot_date") == "2026-01-03")
    dedupe_window = Window.partitionBy("order_id").orderBy(
        F.col("updated_at").desc(), F.col("status").asc()
    )
    deduped = orders.withColumn("_rn", F.row_number().over(dedupe_window)).filter("_rn = 1").drop("_rn")

    def run(sql: str):
        return spark.sql(sql)

    def t1():
        got = {r["status"]: (r["order_count"], round(r["revenue"], 2)) for r in run(Q1_REVENUE_BY_STATUS).collect()}
        exp = {r["status"]: (r["order_count"], round(r["revenue"], 2)) for r in
               orders.groupBy("status").agg(F.count("*").alias("order_count"),
                                            F.sum("amount").alias("revenue")).collect()}
        assert_equal(got, exp)

    def t2():
        got = {r["channel"]: r["order_count"] for r in run(Q2_COMPLETED_BY_CHANNEL).collect()}
        exp = {r["channel"]: r["order_count"] for r in
               orders.filter("status = 'COMPLETED' AND order_date = '2026-01-05'")
               .groupBy("channel").agg(F.count("*").alias("order_count")).collect()}
        assert_equal(got, exp)

    def t3():
        exp = orders.select("order_id").distinct().join(
            items.select("order_id").distinct(), "order_id", "left_anti").count()
        assert_equal(run(Q3_ORDERS_WITHOUT_ITEMS).first()["missing_orders"], exp)

    def t4():
        exp = items.join(orders.select("order_id").distinct(), "order_id", "left_anti").count()
        assert_equal(run(Q4_ORPHAN_ITEMS).first()["orphan_items"], exp)

    def t5():
        row = run(Q5_NULL_CUSTOMER_LOSS).first()
        exp_inner = orders.join(latest, "customer_id", "inner").count()
        exp_left = orders.join(latest, "customer_id", "left").count()
        assert_equal((row["inner_rows"], row["left_rows"]), (exp_inner, exp_left))
        assert_equal(exp_left > exp_inner, True, "the LEFT join must keep more rows — that gap is your data loss")

    def t6():
        row = run(Q6_DEDUPED_REVENUE).first()
        ref = deduped.filter("status = 'COMPLETED'")
        exp = ref.agg(F.count("*").alias("c"), F.sum(F.coalesce("amount", F.lit(0.0))).alias("r")).first()
        assert_equal(row["order_count"], exp["c"])
        assert_equal(round(row["revenue"], 2), round(exp["r"], 2))

    def t7():
        got = {r["segment"]: (r["customers"], round(r["revenue"], 2)) for r in run(Q7_SEGMENT_HAVING).collect()}
        exp_df = (deduped.filter("status = 'COMPLETED'").join(latest, "customer_id")
                  .groupBy("segment")
                  .agg(F.countDistinct("customer_id").alias("customers"),
                       F.sum(F.coalesce("amount", F.lit(0.0))).alias("revenue"))
                  .filter("revenue > 1000000"))
        exp = {r["segment"]: (r["customers"], round(r["revenue"], 2)) for r in exp_df.collect()}
        assert_equal(got, exp)

    for name, fn in [("1. revenue by status", t1), ("2. filter before group", t2),
                     ("3. orders without items (anti join)", t3), ("4. orphan items", t4),
                     ("5. inner vs left row loss", t5), ("6. deduped revenue", t6),
                     ("7. segment revenue + HAVING", t7)]:
        check(name, fn)

    print("\nRecall: qa/week1.md Day 5 — Q2, Q3, Q5, Q7")
    spark.stop()


if __name__ == "__main__":
    main()
