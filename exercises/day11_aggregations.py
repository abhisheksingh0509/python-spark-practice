"""Day 11 — Aggregations and Spark window functions.

Run:  python exercises/day11_aggregations.py

Theme: getting the right number in the fewest passes, deterministically.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, functions as F  # noqa: E402

from src.asserts import assert_close, assert_equal, check, header  # noqa: E402
from src.spark_utils import count_operator, get_spark, load  # noqa: E402


def multi_grain(orders: DataFrame) -> DataFrame:
    """Task 1. Compute THREE grains in ONE pass: revenue by (status, channel), by (status),
    and the grand total.

    Return columns (status, channel, revenue, level) where `level` is 0 for the finest grain,
    1 for status-only, 2 for the grand total. Derive `level` with grouping()/grouping_id().
    Careful: grouping_id() is a BITMASK over the grouping columns, not a level counter.
    Constraint: the plan must contain exactly ONE Exchange — three separate groupBys would
    read and shuffle the data three times.
    TODO: GROUPING SETS (via spark.sql or .cube/.rollup) is the tool.
    """
    raise NotImplementedError


def exact_vs_approx(events: DataFrame) -> DataFrame:
    """Task 2. Return ONE row (exact_users, approx_users) = distinct customer_id in `events`,
    computed exactly and with the HyperLogLog approximation.

    TODO: approx_count_distinct is one pass, mergeable across days, and ~2% error. Know the
    trade-off out loud: exact distinct needs a full dedup shuffle and cannot be merged
    incrementally.
    """
    raise NotImplementedError


def deterministic_pick(orders: DataFrame) -> DataFrame:
    """Task 3. For each customer_id, return the amount of their LATEST order:
    columns (customer_id, latest_amount).

    Constraint: must be deterministic. `first()` in an aggregation is not — it returns whatever
    row the executor saw first, which changes between runs.
    TODO: there is a built-in for exactly this that avoids a window entirely.
    """
    raise NotImplementedError


def stable_pivot(orders: DataFrame) -> DataFrame:
    """Task 4. Pivot revenue by status (rows) across channel (columns).

    Return columns exactly: status, mobile, store, web.
    Constraint: the output schema must be STABLE — it must not depend on which channel values
    happen to exist in today's data.
    TODO: pass the value list explicitly. Without it Spark runs an extra job to discover the
    values AND your downstream consumers break whenever a value appears or disappears.
    """
    raise NotImplementedError


def top_n_per_group(items: DataFrame, products: DataFrame, n: int = 3) -> DataFrame:
    """Task 5. Top `n` products by quantity within each category, WITHOUT a window function.

    Return (category, product_id, qty, rank_in_cat) with rank_in_cat 1..n.
    TODO: aggregate to (category, product_id, qty), then per category build a sorted array of
    structs and slice it to n, then explode. This keeps one shuffle and avoids sorting every
    row of every group. Deterministic tiebreaker: qty DESC, then product_id ASC.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 11 — Aggregations")
    spark = get_spark("day11", shuffle_partitions=8)
    orders, events = load(spark, "orders"), load(spark, "events")
    items, products = load(spark, "order_items"), load(spark, "products")

    def t1():
        df = multi_grain(orders)
        assert_equal(sorted(df.columns), ["channel", "level", "revenue", "status"], "columns")
        assert_equal(count_operator(df, "Exchange"), 1, "Exchange nodes (one pass, not three)")
        grand = df.filter("level = 2").collect()
        assert_equal(len(grand), 1, "exactly one grand-total row")
        exp_total = orders.agg(F.sum("amount")).first()[0]
        assert_close(grand[0]["revenue"], exp_total, tol=0.01, label="grand total")
        n_status = df.filter("level = 1").count()
        assert_equal(n_status, orders.select("status").distinct().count(), "status-level rows")

    def t2():
        r = exact_vs_approx(events).first()
        exact = events.select("customer_id").distinct().count()
        assert_equal(r["exact_users"], exact)
        err = abs(r["approx_users"] - exact) / exact
        assert_equal(err < 0.05, True, f"approx should be within ~5%, got {err:.3%}")

    def t3():
        df = deterministic_pick(orders)
        assert_equal(sorted(df.columns), ["customer_id", "latest_amount"], "columns")
        again = deterministic_pick(orders).withColumnRenamed("latest_amount", "a2")
        diff = df.join(again, "customer_id").filter("latest_amount <> a2 OR "
                                                    "(latest_amount IS NULL) <> (a2 IS NULL)").count()
        assert_equal(diff, 0, "recomputing must give the same answer")
        assert_equal(df.count(), orders.select("customer_id").distinct().count())

    def t4():
        df = stable_pivot(orders)
        assert_equal(df.columns, ["status", "mobile", "store", "web"], "columns (stable, alphabetical)")
        row = df.filter("status = 'COMPLETED'").first()
        exp = (orders.filter("status = 'COMPLETED' AND channel = 'web'")
               .agg(F.sum("amount")).first()[0])
        assert_close(row["web"], exp, tol=0.01, label="COMPLETED/web revenue")

    def t5():
        df = top_n_per_group(items, products, 3)
        assert_equal(df.columns, ["category", "product_id", "qty", "rank_in_cat"], "columns")
        n_cats = products.select("category").distinct().count()
        assert_equal(df.count(), n_cats * 3, "n per category")
        assert_equal(df.filter("rank_in_cat NOT BETWEEN 1 AND 3").count(), 0)
        # cross-check the winner of one category against a plain aggregate
        cat = df.select("category").first()["category"]
        got = df.filter((F.col("category") == cat) & (F.col("rank_in_cat") == 1)).first()
        exp = (items.join(products.select("product_id", "category"), "product_id")
               .filter(F.col("category") == cat)
               .groupBy("product_id").agg(F.sum("quantity").alias("qty"))
               .orderBy(F.col("qty").desc(), F.col("product_id").asc()).first())
        assert_equal((got["product_id"], got["qty"]), (exp["product_id"], exp["qty"]))

    for name, fn in [("1. GROUPING SETS, one pass", t1), ("2. exact vs approx distinct", t2),
                     ("3. deterministic latest pick", t3), ("4. stable pivot", t4),
                     ("5. top-N per group without a window", t5)]:
        check(name, fn)

    print("\nRecall: qa/week2.md Day 11 — Q1, Q3, Q4, Q8")
    spark.stop()


if __name__ == "__main__":
    main()
