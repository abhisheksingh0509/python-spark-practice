"""Day 37 — Spark 4.3 Auto CDC: Production SCD1 & SCD2 on Snapshot History.

Run:  python exercises/day37_auto_cdc.py

Declarative Change Data Capture (Auto CDC) using `data/customers` (15,000 rows across 3 daily snapshots):
  * SCD Type 1: In-place dimension overwrite maintaining latest state per key
  * SCD Type 2: Automated half-open validity intervals [valid_from, valid_to) with `is_current`
  * Selective version tracking: `track_history_column_list` (only version on critical columns)
  * Validating the 4 SCD2 invariants (no overlaps, no bad intervals, exactly one current)
  * Point-in-time as-of join attaching historical customer city to orders
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, Window, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def auto_cdc_scd1(customers: DataFrame) -> DataFrame:
    """Task 1. Declarative SCD Type 1 on customer snapshots.

    TODO: For each `customer_id`, retain only the latest snapshot (ordered by `snapshot_date`).
    Return (customer_id, city, segment, snapshot_date).
    Verify that row count equals exactly distinct `customer_id` count.
    """
    raise NotImplementedError


def auto_cdc_scd2(customers: DataFrame, track_cols: list[str]) -> DataFrame:
    """Task 2. Declarative SCD Type 2 tracking `track_cols`.

    Algorithm:
      1. Hash `track_cols`.
      2. Keep snapshot rows only when the hash differs from the previous snapshot (or first).
      3. Set valid_from = snapshot_date.
      4. Set valid_to = LEAD(snapshot_date) or '9999-12-31'.
      5. Set is_current = (valid_to == '9999-12-31').
    Return: [customer_id, *track_cols, 'valid_from', 'valid_to', 'is_current']
    """
    raise NotImplementedError


def validate_scd2_invariants(scd: DataFrame) -> dict[str, int]:
    """Task 3. Validate the 4 critical SCD2 invariant checks (all must be 0):
      - not_exactly_one_current: customers without exactly 1 row with is_current=True
      - overlapping: rows where valid_from < previous version's valid_to
      - bad_interval: rows where valid_from >= valid_to
      - duplicate_version: duplicate (customer_id, valid_from) pairs
    """
    raise NotImplementedError


def point_in_time_as_of_join(orders: DataFrame, scd2_customers: DataFrame) -> DataFrame:
    """Task 4. Point-in-time historical join:
    Attach the customer's city that was effective on `order_date`.
    Join condition:
      orders.customer_id == scd2.customer_id
      AND orders.order_date >= scd2.valid_from
      AND orders.order_date < scd2.valid_to
    Return: [order_id, order_date, customer_id, city]
    Must NOT duplicate fact rows!
    """
    raise NotImplementedError


def main() -> None:
    header("Day 37 — Auto CDC: SCD Type 1 & Type 2 Production Engine")
    spark = get_spark("day37", shuffle_partitions=4)
    customers = load(spark, "customers")
    orders = load(spark, "orders").filter("status = 'COMPLETED'").limit(5000)
    n_cust = customers.select("customer_id").distinct().count()

    def t1():
        s1 = auto_cdc_scd1(customers)
        assert_equal(s1.count(), n_cust)
        assert_equal(s1.columns, ["customer_id", "city", "segment", "snapshot_date"])
        print(f"       SCD1: {s1.count():,} current customers in dimension table.")

    def t2_t3():
        scd2 = auto_cdc_scd2(customers, ["city", "segment"])
        assert_equal(scd2.select("customer_id").distinct().count(), n_cust)
        assert_equal(scd2.count() > n_cust, True, "Attribute changes between snapshots must generate history rows")
        assert_equal(scd2.filter("is_current").count(), n_cust)

        # Invariants check
        violations = validate_scd2_invariants(scd2)
        assert_equal(violations, {
            "not_exactly_one_current": 0,
            "overlapping": 0,
            "bad_interval": 0,
            "duplicate_version": 0,
        })
        print(f"       SCD2: {scd2.count():,} versions ({scd2.count() - n_cust:,} changes captured). Invariants = 0 violations.")

    def t4():
        scd2 = auto_cdc_scd2(customers, ["city", "segment"])
        joined = point_in_time_as_of_join(orders, scd2)
        assert_equal(joined.columns, ["order_id", "order_date", "customer_id", "city"])
        # No fan out
        order_counts = joined.groupBy("order_id").count()
        assert_equal(order_counts.filter("count > 1").count(), 0, "as-of join must never duplicate order rows")
        print(f"       As-of join resolved {joined.count():,} orders without fan-out!")

    for name, fn in [
        ("1. declarative auto cdc scd1 overwrite", t1),
        ("2 & 3. declarative scd2 versioning and 4 invariant validations", t2_t3),
        ("4. point-in-time as-of fact join without fan-out", t4),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
