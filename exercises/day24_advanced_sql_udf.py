"""Day 24 — Advanced analytics SQL, and the UDF performance ladder.

Run:  python exercises/day24_advanced_sql_udf.py

Two halves:
  * SQL patterns that come up in every analytics interview (sessionisation, MoM growth,
    percentiles, churn)
  * measuring — not asserting — how much a Python UDF actually costs versus a pandas UDF
    versus a built-in
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_close, assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, register_views  # noqa: E402

SESSION_GAP_SECONDS = 1800

Q_SESSIONS = """
-- Task 1. Columns: customer_id, session_num, events, session_start, session_end
-- Sessionise `events` per customer with a 30-minute inactivity gap, using event_ts.
-- Pattern: flag a new session when the gap from LAG(event_ts) exceeds 1800s (or there is no
-- previous row), then take a running SUM of that flag as the session number.
-- Restrict to customer_id IN ('C0000007','C0000042') so the check is fast. Order by
-- customer_id, session_num.
-- TODO
"""

Q_MOM = """
-- Task 2. Columns: category, mth, revenue, prev_revenue, mom_pct
-- Monthly revenue per product category from order_items + products, with the previous month
-- and the percent change. Use date_trunc('month', o.order_date) via a join to orders, and
-- COMPLETED orders only. revenue = SUM(i.quantity * i.unit_price * (1 - i.discount_pct)).
-- Guard the division against zero. Order by category, mth.
-- TODO
"""

Q_CHURN = """
-- Task 3. Columns: customer_id, recent, prior, pct_change
-- Compare each customer's COMPLETED revenue in 2026-01-08..2026-01-14 (recent) against
-- 2026-01-01..2026-01-07 (prior). Keep only customers with >= 4 orders in the PRIOR window
-- whose revenue fell by more than 50%. pct_change = 100*(recent-prior)/prior.
-- Treat a customer with no recent orders as recent = 0. Order by pct_change, customer_id.
-- TODO
"""


def percentiles_exact_and_approx(orders: DataFrame) -> DataFrame:
    """Task 4. Return ONE row (p50_exact, p50_approx, p95_approx) of `amount`.

    TODO: percentile() is exact and sorts every value per group; percentile_approx() is a
    one-pass sketch with a tunable accuracy. Know which you would ship at 10 TB and why.
    """
    raise NotImplementedError


def label_python_udf(orders: DataFrame) -> DataFrame:
    """Task 5a. Bucket `amount` into 'small' (<100), 'medium' (<500), 'large' using a
    ROW-AT-A-TIME Python UDF. Return (order_id, bucket).

    TODO: the slow baseline you are about to measure.
    """
    raise NotImplementedError


def label_pandas_udf(orders: DataFrame) -> DataFrame:
    """Task 5b. Same output, using a VECTORISED pandas UDF (Series -> Series).

    TODO: @pandas_udf("string"); operate on the whole pandas Series, no Python-level row loop.
    """
    raise NotImplementedError


def label_builtin(orders: DataFrame) -> DataFrame:
    """Task 5c. Same output using only built-in Column expressions.

    TODO: when/otherwise. No Python involved at all — this stays inside generated JVM code.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 24 — Advanced SQL & the UDF ladder")
    spark = get_spark("day24", shuffle_partitions=8)
    t = register_views(spark)
    orders, items, products, events = t["orders"], t["order_items"], t["products"], t["events"]

    def t1():
        got = spark.sql(Q_SESSIONS)
        assert_equal(got.columns, ["customer_id", "session_num", "events",
                                   "session_start", "session_end"], "columns")
        assert_equal(got.count() > 0, True, "must return sessions")
        # totals must reconcile: every event belongs to exactly one session
        exp_events = events.filter("customer_id IN ('C0000007','C0000042')").count()
        assert_equal(got.agg(F.sum("events")).first()[0], exp_events,
                     "sessionisation must not lose or duplicate an event")
        assert_equal(got.filter("session_start > session_end").count(), 0)
        print(f"       {exp_events} events -> {got.count()} sessions")

    def t2():
        got = spark.sql(Q_MOM)
        assert_equal(got.columns, ["category", "mth", "revenue", "prev_revenue", "mom_pct"], "columns")
        n_cat = products.select("category").distinct().count()
        assert_equal(got.count(), n_cat, "one month of data -> one row per category")
        assert_equal(got.filter("prev_revenue IS NOT NULL").count(), 0,
                     "with a single month, every prev_revenue is NULL — say why out loud")
        total = got.agg(F.sum("revenue")).first()[0]
        exp = (items.join(products.select("product_id", "category"), "product_id")
               .join(orders.filter("status = 'COMPLETED'").select("order_id").distinct(), "order_id")
               .agg(F.sum(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct")))).first()[0])
        assert_close(total, exp, tol=1.0, label="total revenue reconciles")

    def t3():
        got = spark.sql(Q_CHURN)
        assert_equal(got.columns, ["customer_id", "recent", "prior", "pct_change"], "columns")
        assert_equal(got.filter("pct_change > -50").count(), 0, "only >50% drops qualify")
        assert_equal(got.filter("prior <= 0").count(), 0, "prior revenue must be positive")
        print(f"       {got.count()} churn-risk customers")

    def t4():
        r = percentiles_exact_and_approx(orders).first()
        assert_equal(abs(r["p50_exact"] - r["p50_approx"]) / r["p50_exact"] < 0.05, True,
                     "approx median should be within ~5% of exact")
        assert_equal(r["p95_approx"] > r["p50_approx"], True, "p95 > p50")
        print(f"       p50 exact {r['p50_exact']:.2f} / approx {r['p50_approx']:.2f}, "
              f"p95 approx {r['p95_approx']:.2f}")

    def t5():
        results = {}
        for name, fn in [("python_udf", label_python_udf), ("pandas_udf", label_pandas_udf),
                         ("builtin", label_builtin)]:
            df = fn(orders)
            assert_equal(df.columns, ["order_id", "bucket"], f"{name} columns")
            t0 = time.perf_counter()
            counts = {r["bucket"]: r["n"] for r in
                      df.groupBy("bucket").agg(F.count(F.lit(1)).alias("n")).collect()}
            results[name] = (time.perf_counter() - t0, counts)

        base = results["builtin"][1]
        for name, (_, counts) in results.items():
            assert_equal(counts, base, f"{name} must produce identical buckets")
        for name, (secs, _) in results.items():
            print(f"       {name:<12} {secs:6.2f}s")
        assert_equal(results["builtin"][0] < results["python_udf"][0], True,
                     "the built-in must beat the row-at-a-time Python UDF")

    for name, fn in [("1. sessionisation", t1), ("2. month-over-month", t2),
                     ("3. churn signal", t3), ("4. percentiles exact vs approx", t4),
                     ("5. UDF ladder (timed)", t5)]:
        check(name, fn)

    print("\nRecall: qa/week4.md Day 24 — Q1, Q2, Q4, Q5")
    spark.stop()


if __name__ == "__main__":
    main()
