"""Day 20 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window, functions as F  # noqa: E402

import exercises.day20_scd2 as ex  # noqa: E402
from exercises.day20_scd2 import END_OF_TIME, TRACKED  # noqa: E402


def attr_hash(df, cols):
    # Normalise, sentinel the NULLs, and use a separator that cannot appear in the data.
    # Skip any of those three and you get either phantom changes or missed ones.
    parts = [F.coalesce(F.trim(F.col(c).cast("string")), F.lit("<null>")) for c in cols]
    return df.withColumn("attr_hash", F.sha2(F.concat_ws("||", *parts), 256))


def build_scd2(customers):
    hashed = attr_hash(customers, TRACKED)
    w = Window.partitionBy("customer_id").orderBy("snapshot_date")

    # Keep a snapshot row only when the tracked attributes actually CHANGED (or it is the
    # customer's first). This is why we hash: one comparison instead of N null-safe ones, and
    # "what counts as a change" becomes an explicit, reviewable list.
    changes = (hashed
               .withColumn("_prev", F.lag("attr_hash").over(w))
               .filter(F.col("_prev").isNull() | (F.col("_prev") != F.col("attr_hash"))))

    # valid_to = the NEXT version's valid_from -> half-open [from, to): no gaps, no overlaps,
    # and no date_sub(x, 1) arithmetic that breaks the day your grain becomes timestamps.
    versioned = (changes
                 .withColumn("valid_from", F.col("snapshot_date"))
                 .withColumn("valid_to", F.coalesce(
                     F.lead("snapshot_date").over(w), F.to_date(F.lit(END_OF_TIME))))
                 .withColumn("is_current", F.col("valid_to") == F.to_date(F.lit(END_OF_TIME))))

    return versioned.select("customer_id", "city", "segment", "attr_hash",
                            "valid_from", "valid_to", "is_current")


def validate_scd2(scd):
    w = Window.partitionBy("customer_id").orderBy("valid_from")
    with_prev = scd.withColumn("_prev_to", F.lag("valid_to").over(w))
    return {
        "not_exactly_one_current": (scd.filter("is_current").groupBy("customer_id").count()
                                    .filter("count <> 1").count()),
        "overlapping": with_prev.filter(F.col("_prev_to").isNotNull() &
                                        (F.col("valid_from") < F.col("_prev_to"))).count(),
        "bad_interval": scd.filter(F.col("valid_from") >= F.col("valid_to")).count(),
        "duplicate_version": (scd.groupBy("customer_id", "valid_from").count()
                              .filter("count > 1").count()),
    }


def as_of_join(orders, scd):
    # Equality on the key PLUS a range predicate: Spark hash-partitions on customer_id and
    # evaluates the range within the partition, so this stays a normal (cheap) equi-join shape.
    cond = ((orders.customer_id == scd.customer_id) &
            (orders.order_date >= scd.valid_from) &
            (orders.order_date < scd.valid_to))
    return orders.join(scd, cond, "inner").select("order_id", "order_date", "city")


def current_only(scd):
    return scd.filter("is_current").select("customer_id", "city", "segment")


ex.attr_hash = attr_hash
ex.build_scd2 = build_scd2
ex.validate_scd2 = validate_scd2
ex.as_of_join = as_of_join
ex.current_only = current_only

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Rebuilding from snapshots with LAG/LEAD is ONE windowed pass over all history. Replaying an
     incremental merge N times gets the same answer far more slowly and with more bugs. Know
     both, and say which you would use for a backfill vs a nightly load.
  * Half-open [valid_from, valid_to) is the choice that makes the as-of join a clean
     `>= from AND < to` with no off-by-one-day arithmetic. Be consistent and document it.
  * The four validations are the deliverable, not an extra. An SCD2 table with overlapping
     intervals or two current rows produces wrong history silently, for months.
  * In production you would also carry a surrogate key (one per VERSION) and stamp it onto the
     fact at load time, so downstream queries do a plain equi-join instead of repeating this
     range join in every report.
  * Deletes: with a full snapshot feed, a customer_id that disappears should have its open row
     closed. Decide that policy explicitly — an incremental feed cannot tell "deleted" from
     "unchanged".
""")
