"""Day 20 — Slowly Changing Dimensions, Type 2, built by hand.

Run:  python exercises/day20_scd2.py

`data/customers` holds three daily snapshots (2026-01-01..03). Between them, ~5% of customers
change city and a few change segment. Your job: turn three snapshots into a proper SCD2 history
table, validate its invariants, and join a fact to it point-in-time.

Contract for the table you build:
    customer_id, city, segment, attr_hash, valid_from (date), valid_to (date), is_current (bool)
Half-open intervals: [valid_from, valid_to). Open rows use valid_to = 9999-12-31.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, Window, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402

TRACKED = ["city", "segment"]
END_OF_TIME = "9999-12-31"


def attr_hash(df: DataFrame, cols: list[str]) -> DataFrame:
    """Task 1. Add `attr_hash` = a stable hash of the TRACKED columns.

    TODO: normalise before hashing — cast to string, trim, and give NULL an explicit sentinel so
    NULL and '' cannot collide. Use a separator that cannot occur in the data, otherwise
    ('ab','c') and ('a','bc') hash identically.
    """
    raise NotImplementedError


def build_scd2(customers: DataFrame) -> DataFrame:
    """Task 2. Build the SCD2 table from the snapshot history.

    Algorithm (the "rebuild from snapshots" one — much simpler than replaying merges):
      1. hash the tracked attributes per (customer_id, snapshot_date)
      2. keep only rows where the hash DIFFERS from the previous snapshot for that customer
         (LAG), plus each customer's first snapshot
      3. valid_from = snapshot_date
         valid_to   = LEAD(snapshot_date), or 9999-12-31 for the newest version
         is_current = (valid_to = 9999-12-31)

    Return exactly: customer_id, city, segment, attr_hash, valid_from, valid_to, is_current
    TODO
    """
    raise NotImplementedError


def validate_scd2(scd: DataFrame) -> dict[str, int]:
    """Task 3. Return a dict of violation COUNTS (all must be 0):

        not_exactly_one_current   customers whose is_current row count != 1
        overlapping               rows where valid_from < the previous version's valid_to
        bad_interval              rows where valid_from >= valid_to
        duplicate_version         duplicate (customer_id, valid_from) pairs

    TODO: these four assertions are what you run after every SCD2 load. SCD2 bugs are silent —
    they surface months later as a wrong historical report.
    """
    raise NotImplementedError


def as_of_join(orders: DataFrame, scd: DataFrame) -> DataFrame:
    """Task 4. Point-in-time join: attach the city that was effective ON the order date.

    Return (order_id, order_date, city), one row per matched order — no fan-out.
    TODO: equality on customer_id PLUS a range predicate on the validity interval. Half-open:
    order_date >= valid_from AND order_date < valid_to.
    """
    raise NotImplementedError


def current_only(scd: DataFrame) -> DataFrame:
    """Task 5. The "current state" view a Type-1 consumer would use: one row per customer.

    Return (customer_id, city, segment).
    TODO
    """
    raise NotImplementedError


def main() -> None:
    header("Day 20 — SCD Type 2")
    spark = get_spark("day20", shuffle_partitions=8)
    customers = load(spark, "customers")
    # Dedupe the fact first — `orders` carries ~2% duplicate order_id by design, and we want
    # task 4 to measure JOIN fan-out, not the source's own duplicates.
    _w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc(), F.col("status").asc())
    orders = (load(spark, "orders").withColumn("_rn", F.row_number().over(_w))
              .filter("_rn = 1").drop("_rn"))
    n_customers = customers.select("customer_id").distinct().count()

    built = {}

    def t1():
        df = attr_hash(customers, TRACKED)
        assert_equal("attr_hash" in df.columns, True, "attr_hash column")
        # identical attributes must hash identically, different ones must not
        two = df.select("city", "segment", "attr_hash").distinct()
        assert_equal(two.select("attr_hash").distinct().count(), two.count(),
                     "distinct (city, segment) pairs must have distinct hashes")

    def t2():
        scd = build_scd2(customers)
        built["scd"] = scd
        assert_equal(scd.columns, ["customer_id", "city", "segment", "attr_hash",
                                   "valid_from", "valid_to", "is_current"], "columns")
        assert_equal(scd.select("customer_id").distinct().count(), n_customers, "every customer present")
        assert_equal(scd.count() > n_customers, True, "some customers changed -> more rows than customers")
        assert_equal(scd.filter("is_current").count(), n_customers, "exactly one open row each")
        changed = scd.count() - n_customers
        print(f"       {n_customers:,} customers -> {scd.count():,} versions ({changed:,} changes captured)")

    def t3():
        v = validate_scd2(built["scd"])
        assert_equal(v, {"not_exactly_one_current": 0, "overlapping": 0,
                         "bad_interval": 0, "duplicate_version": 0})

    def t4():
        df = as_of_join(orders, built["scd"])
        assert_equal(df.columns, ["order_id", "order_date", "city"], "columns")
        assert_equal(df.filter("city IS NULL").count(), 0, "matched rows must all resolve a city")
        # no fan-out: at most one version can be valid on any given date
        assert_equal(df.groupBy("order_id").count().filter("count > 1").count(), 0,
                     "an as-of join must never duplicate a fact row")

    def t5():
        df = current_only(built["scd"])
        assert_equal(df.columns, ["customer_id", "city", "segment"], "columns")
        assert_equal(df.count(), n_customers, "exactly one row per customer")
        latest = customers.filter("snapshot_date = '2026-01-03'").select("customer_id", "city", "segment")
        diff = (df.alias("a").join(latest.alias("b"), "customer_id")
                .filter("a.city <> b.city OR a.segment <> b.segment").count())
        assert_equal(diff, 0, "the current view must equal the newest snapshot")

    for name, fn in [("1. attribute hash", t1), ("2. build SCD2 from snapshots", t2),
                     ("3. validate invariants", t3), ("4. point-in-time as-of join", t4),
                     ("5. current-state view", t5)]:
        check(name, fn)

    print("\nRecall: qa/week4.md Day 20 — Q3, Q4, Q5, Q6")
    spark.stop()


if __name__ == "__main__":
    main()
