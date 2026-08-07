"""Day 06 — SQL window functions against the real dataset.

Run:  python exercises/day06_sql_windows.py

Views: customers, products, orders, order_items, events
Every task is checked against an independently computed reference, so correct logic passes.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, register_views  # noqa: E402

Q1_DEDUPE = """
-- Task 1. Columns: order_id, amount, status
-- One row per order_id: the greatest updated_at, tie-broken by status ASC.
-- Return ONLY the 5 order_ids in the list below (so the check is fast), ordered by order_id.
--   WHERE order_id IN ('O0000000001','O0000000002','O0000000003','O0000000004','O0000000005')
-- Apply the filter AFTER the window (think about why it cannot go in the same WHERE).
-- TODO
"""

Q2_RANK_IN_COUNTRY = """
-- Task 2. Columns: customer_id, city, revenue, rnk
-- Deduped COMPLETED orders joined to the 2026-01-03 customer snapshot.
-- revenue = SUM(COALESCE(amount,0)) per customer.
-- rnk = DENSE_RANK() by revenue DESC within each city.
-- Return only rows where rnk <= 3, ordered by city, rnk, customer_id.
-- TODO
"""

Q3_RUNNING_TOTAL = """
-- Task 3. Columns: order_date, daily_revenue, running_revenue
-- Daily COMPLETED revenue (deduped) and its cumulative total ordered by order_date.
-- Use an explicit ROWS frame. Order by order_date.
-- TODO
"""

Q4_DAY_OVER_DAY = """
-- Task 4. Columns: order_date, daily_revenue, prev_revenue, delta
-- Same daily series; prev_revenue via LAG, delta = daily_revenue - prev_revenue
-- (NULL on the first day). Order by order_date.
-- TODO
"""

Q5_STREAKS = """
-- Task 5. Columns: customer_id, streak_len
-- Longest run of CONSECUTIVE order_dates per customer, over deduped COMPLETED orders.
-- Classic gaps-and-islands: DISTINCT the dates first, then date - ROW_NUMBER() is constant
-- within a streak. Return only customers with streak_len >= 6, ordered by
-- streak_len DESC, customer_id ASC.
-- TODO
"""

Q6_TOP_PRODUCT_PER_CATEGORY = """
-- Task 6. Columns: category, product_id, revenue, rn
-- revenue per product = SUM(quantity * unit_price * (1 - discount_pct)) from order_items
-- joined to products. rn = ROW_NUMBER() by revenue DESC, product_id ASC within category.
-- Keep rn <= 2. Order by category, rn.
-- TODO
"""

Q7_ROWS_VS_RANGE = """
-- Task 7. Columns: rows_total, range_total   (one row)
-- Prove that ROWS and RANGE frames differ when the ORDER BY column has ties.
-- Use exactly this inline input:   VALUES (1, 10), (1, 20), (2, 30) AS t(d, amt)
-- For the single row where d = 1 AND amt = 10, compute both cumulative sums:
--   rows_total  = SUM(amt) OVER (ORDER BY d ROWS  BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
--   range_total = SUM(amt) OVER (ORDER BY d RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
-- Then filter down to that one row. Expect (10, 30): RANGE swallows the d=1 peer worth 20,
-- which is exactly the bug behind every "my running total is too high on days with ties".
-- TODO
"""


def main() -> None:
    header("Day 06 — SQL window functions")
    spark = get_spark("day06")
    t = register_views(spark)
    orders, items, products, customers = t["orders"], t["order_items"], t["products"], t["customers"]

    w_dedupe = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc(), F.col("status").asc())
    deduped = orders.withColumn("_rn", F.row_number().over(w_dedupe)).filter("_rn = 1").drop("_rn")
    completed = deduped.filter("status = 'COMPLETED'")
    latest_cust = customers.filter(F.col("snapshot_date") == "2026-01-03")
    daily = (completed.groupBy("order_date")
             .agg(F.sum(F.coalesce("amount", F.lit(0.0))).alias("daily_revenue"))
             .orderBy("order_date"))

    def rows(df, *cols):
        return [tuple(round(v, 2) if isinstance(v, float) else v for v in r) for r in df.select(*cols).collect()]

    def t1():
        ids = ["O000000000%d" % i for i in range(1, 6)]
        got = rows(spark.sql(Q1_DEDUPE), "order_id", "amount", "status")
        exp = rows(deduped.filter(F.col("order_id").isin(ids)).orderBy("order_id"),
                   "order_id", "amount", "status")
        assert_equal(got, exp)

    def t2():
        rev = (completed.join(latest_cust, "customer_id")
               .groupBy("customer_id", "city")
               .agg(F.sum(F.coalesce("amount", F.lit(0.0))).alias("revenue")))
        exp_df = (rev.withColumn("rnk", F.dense_rank().over(
            Window.partitionBy("city").orderBy(F.col("revenue").desc())))
            .filter("rnk <= 3").orderBy("city", "rnk", "customer_id"))
        assert_equal(rows(spark.sql(Q2_RANK_IN_COUNTRY), "customer_id", "city", "revenue", "rnk"),
                     rows(exp_df, "customer_id", "city", "revenue", "rnk"))

    def t3():
        exp_df = daily.withColumn("running_revenue", F.sum("daily_revenue").over(
            Window.orderBy("order_date").rowsBetween(Window.unboundedPreceding, Window.currentRow)))
        assert_equal(rows(spark.sql(Q3_RUNNING_TOTAL), "order_date", "daily_revenue", "running_revenue"),
                     rows(exp_df.orderBy("order_date"), "order_date", "daily_revenue", "running_revenue"))

    def t4():
        w = Window.orderBy("order_date")
        exp_df = (daily.withColumn("prev_revenue", F.lag("daily_revenue").over(w))
                  .withColumn("delta", F.col("daily_revenue") - F.col("prev_revenue")))
        assert_equal(rows(spark.sql(Q4_DAY_OVER_DAY), "order_date", "daily_revenue", "prev_revenue", "delta"),
                     rows(exp_df.orderBy("order_date"), "order_date", "daily_revenue", "prev_revenue", "delta"))

    def t5():
        d = completed.select("customer_id", "order_date").distinct()
        grp = d.withColumn("grp", F.expr(
            "date_sub(order_date, cast(row_number() over "
            "(partition by customer_id order by order_date) as int))"))
        exp_df = (grp.groupBy("customer_id", "grp").agg(F.count("*").alias("l"))
                  .groupBy("customer_id").agg(F.max("l").alias("streak_len"))
                  .filter("streak_len >= 6").orderBy(F.col("streak_len").desc(), F.col("customer_id")))
        assert_equal(rows(spark.sql(Q5_STREAKS), "customer_id", "streak_len"),
                     rows(exp_df, "customer_id", "streak_len"))

    def t6():
        # products also has a unit_price column; drop it before joining or every reference to
        # unit_price is AMBIGUOUS_REFERENCE. Projecting the dimension down to what you need is
        # the habit that avoids this and makes the join cheaper.
        rev = (items.join(products.select("product_id", "category"), "product_id")
               .groupBy("category", "product_id")
               .agg(F.sum(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct"))).alias("revenue")))
        exp_df = (rev.withColumn("rn", F.row_number().over(
            Window.partitionBy("category").orderBy(F.col("revenue").desc(), F.col("product_id").asc())))
            .filter("rn <= 2").orderBy("category", "rn"))
        assert_equal(rows(spark.sql(Q6_TOP_PRODUCT_PER_CATEGORY), "category", "product_id", "revenue", "rn"),
                     rows(exp_df, "category", "product_id", "revenue", "rn"))

    def t7():
        r = spark.sql(Q7_ROWS_VS_RANGE).first()
        assert_equal((r["rows_total"], r["range_total"]), (10, 30),
                     "ROWS counts physical rows; RANGE includes all peers with the same ORDER BY value")

    for name, fn in [("1. dedupe with row_number", t1), ("2. dense_rank per city", t2),
                     ("3. running total (ROWS frame)", t3), ("4. LAG day-over-day", t4),
                     ("5. gaps and islands streaks", t5), ("6. top-N per category", t6),
                     ("7. ROWS vs RANGE", t7)]:
        check(name, fn)

    print("\nRecall: qa/week1.md Day 6 — Q1, Q3, Q5, Q7")
    spark.stop()


if __name__ == "__main__":
    main()
