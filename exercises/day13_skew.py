"""Day 13 — Skew: detect it, then fix it four different ways.

Run:  python exercises/day13_skew.py

`events` was generated so that ~40% of all rows carry customer_id = 'C0000001' (the guest
checkout bucket). That is a realistic sentinel-value skew, and it is the most common shape you
will meet in production.

Order of fixes to consider, cheapest first:
  1. Is the fix semantic? (route the sentinel down a different path — it usually needs no join)
  2. Can the other side be broadcast? (no shuffle => no skewed partition)
  3. AQE skew join
  4. Salting (and prefer salting ONLY the hot keys)
"""

from __future__ import annotations

import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import count_operator, executed_plan, get_spark, load, partition_sizes  # noqa: E402


def hot_keys(events: DataFrame, col: str, min_share: float) -> list[str]:
    """Task 1. Return the values of `col` whose share of total rows is >= min_share,
    ordered by count descending.

    TODO: this is the first command you run on any slow-join ticket. One groupBy + a share
    calculation. Return plain Python strings.
    """
    raise NotImplementedError


def salted_count(events: DataFrame, n_salt: int) -> DataFrame:
    """Task 2. Rows per customer_id, computed with a TWO-STAGE SALTED aggregation.

    Return (customer_id, n) and it must match a plain groupBy exactly.
    TODO: stage 1 groups by (customer_id, salt) so the hot key spreads over n_salt partitions;
    stage 2 re-aggregates the partials by customer_id. Works for any associative aggregate
    (sum/count/min/max) — not for exact count(distinct) or median.
    """
    raise NotImplementedError


def salted_join(events: DataFrame, customers: DataFrame, n_salt: int) -> DataFrame:
    """Task 3. Join events to customers on customer_id using SALTING, with broadcast disabled.

    Return (event_id, customer_id, city). Row count must equal the unsalted inner join.
    TODO: salt the BIG side with a random 0..n_salt-1, and EXPLODE the small side across the
    same range so every salted key still finds its match. Join on (customer_id, salt), then
    drop the salt.
    """
    raise NotImplementedError


def isolate_hot(events: DataFrame, customers: DataFrame, hot: list[str]) -> DataFrame:
    """Task 4. The semantic fix. Split events into hot-key rows and the rest; join only the
    cold rows to `customers`; give the hot rows city = 'GUEST'; union the two back.

    Return (event_id, customer_id, city) with the SAME row count as `events`.
    TODO: this is usually the cheapest and most honest fix — the guest bucket has no real
    customer to look up, so joining it at all was the mistake.
    """
    raise NotImplementedError


def skew_metrics(df: DataFrame, col: str, n: int) -> tuple[float, float]:
    """Task 5. Hash-partition `df` by `col` into n partitions and return
    (max_over_median, max_over_mean) of rows per partition.

    TODO: these two numbers are what you quote in an interview before and after a fix.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 13 — Skew")
    spark = get_spark("day13", shuffle_partitions=16)
    events = load(spark, "events")
    customers = load(spark, "customers").filter("snapshot_date = '2026-01-03'").select("customer_id", "city")

    def t1():
        got = hot_keys(events, "customer_id", 0.10)
        assert_equal(got, ["C0000001"], "only the guest bucket exceeds a 10% share")
        assert_equal(hot_keys(events, "customer_id", 0.90), [], "nothing has a 90% share")

    def t2():
        got = salted_count(events, 32)
        assert_equal(sorted(got.columns), ["customer_id", "n"], "columns")
        exp = events.groupBy("customer_id").agg(F.count(F.lit(1)).alias("n"))
        diff = (got.alias("g").join(exp.alias("e"), "customer_id", "full_outer")
                .filter("g.n IS NULL OR e.n IS NULL OR g.n <> e.n").count())
        assert_equal(diff, 0, "salted result must equal the plain groupBy exactly")

    def t3():
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        try:
            got = salted_join(events, customers, 16)
            assert_equal(got.columns, ["event_id", "customer_id", "city"], "columns")
            exp = events.join(customers, "customer_id").count()
            assert_equal(got.count(), exp, "salting must not change the result")
        finally:
            spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10MB")

    def t4():
        got = isolate_hot(events, customers, ["C0000001"])
        assert_equal(got.columns, ["event_id", "customer_id", "city"], "columns")
        assert_equal(got.count(), events.count(), "every event must survive")
        assert_equal(got.filter("customer_id = 'C0000001'").select("city").distinct().collect()[0][0],
                     "GUEST", "hot rows get the sentinel city")
        assert_equal(got.filter("city IS NULL").count(), 0, "cold rows all matched a customer")

    def t5():
        hot_ratio, _ = skew_metrics(events, "customer_id", 16)
        even_ratio, _ = skew_metrics(events, "event_id", 16)
        assert_equal(hot_ratio > 3, True, f"customer_id must look skewed, got {hot_ratio:.2f}")
        assert_equal(even_ratio < 1.5, True, f"event_id must look even, got {even_ratio:.2f}")
        print(f"       max/median: customer_id = {hot_ratio:.1f}x , event_id = {even_ratio:.2f}x")

    for name, fn in [("1. find the hot keys", t1), ("2. salted two-stage aggregation", t2),
                     ("3. salted join", t3), ("4. isolate the hot key (semantic fix)", t4),
                     ("5. skew metrics", t5)]:
        check(name, fn)

    print("\nAQE skew-join settings to know by name:")
    for k in ("spark.sql.adaptive.skewJoin.enabled",
              "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
              "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",
              "spark.sql.adaptive.advisoryPartitionSizeInBytes"):
        # Note: passing a string default to conf.get() raises for numeric configs
        # ("should be double, but was <unset>"), so read it and catch instead.
        try:
            print(f"  {k} = {spark.conf.get(k)}")
        except Exception as exc:  # noqa: BLE001
            print(f"  {k} = <unavailable: {type(exc).__name__}>")

    print("\nRecall: qa/week3.md Day 13 — Q1, Q2, Q3, Q6")
    spark.stop()


if __name__ == "__main__":
    main()
