"""Day 37 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, Window, functions as F  # noqa: E402

import exercises.day37_auto_cdc as ex  # noqa: E402


def auto_cdc_scd1(customers: DataFrame) -> DataFrame:
    w = Window.partitionBy("customer_id").orderBy(F.col("snapshot_date").desc())
    return (
        customers.withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .select("customer_id", "city", "segment", "snapshot_date")
    )


def auto_cdc_scd2(customers: DataFrame, track_cols: list[str]) -> DataFrame:
    parts = [F.coalesce(F.trim(F.col(c).cast("string")), F.lit("<null>")) for c in track_cols]
    hashed = customers.withColumn("_hash", F.sha2(F.concat_ws("||", *parts), 256))

    w = Window.partitionBy("customer_id").orderBy("snapshot_date")
    changes = (
        hashed.withColumn("_prev_hash", F.lag("_hash").over(w))
        .filter(F.col("_prev_hash").isNull() | (F.col("_prev_hash") != F.col("_hash")))
    )

    versioned = (
        changes.withColumn("valid_from", F.col("snapshot_date"))
        .withColumn(
            "valid_to",
            F.coalesce(F.lead("snapshot_date").over(w), F.to_date(F.lit("9999-12-31"))),
        )
        .withColumn("is_current", F.col("valid_to") == F.to_date(F.lit("9999-12-31")))
    )

    cols = ["customer_id", *track_cols, "valid_from", "valid_to", "is_current"]
    return versioned.select(*cols)


def validate_scd2_invariants(scd: DataFrame) -> dict[str, int]:
    w = Window.partitionBy("customer_id").orderBy("valid_from")
    with_prev = scd.withColumn("_prev_to", F.lag("valid_to").over(w))
    return {
        "not_exactly_one_current": (
            scd.filter("is_current").groupBy("customer_id").count().filter("count <> 1").count()
        ),
        "overlapping": (
            with_prev.filter(F.col("_prev_to").isNotNull() & (F.col("valid_from") < F.col("_prev_to"))).count()
        ),
        "bad_interval": scd.filter(F.col("valid_from") >= F.col("valid_to")).count(),
        "duplicate_version": (
            scd.groupBy("customer_id", "valid_from").count().filter("count > 1").count()
        ),
    }


def point_in_time_as_of_join(orders: DataFrame, scd2_customers: DataFrame) -> DataFrame:
    cond = (
        (orders.customer_id == scd2_customers.customer_id)
        & (orders.order_date >= scd2_customers.valid_from)
        & (orders.order_date < scd2_customers.valid_to)
    )
    return orders.join(scd2_customers, cond, "inner").select(
        "order_id", "order_date", orders.customer_id, "city"
    )


ex.auto_cdc_scd1 = auto_cdc_scd1
ex.auto_cdc_scd2 = auto_cdc_scd2
ex.validate_scd2_invariants = validate_scd2_invariants
ex.point_in_time_as_of_join = point_in_time_as_of_join

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark 4.3 Declarative Auto CDC (`apply_changes`) manages the complexity of:
    - Deduplicating change records per primary key.
    - Closing previous valid_to intervals upon new update arrival.
    - Preserving half-open [valid_from, valid_to) ranges so point-in-time joins never duplicate facts.
  * In production, the 4 invariant validations you ran in Task 3 are run as post-merge test gates.
""")
