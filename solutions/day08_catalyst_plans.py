"""Day 08 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.functions import broadcast, udf  # noqa: E402
from pyspark.sql.types import BooleanType  # noqa: E402

import exercises.day08_catalyst_plans as ex  # noqa: E402


def column_pruned(events):
    # Catalyst pushes the projection into the Parquet scan: only these two column chunks are
    # read off disk. On a 200-column clickstream table this alone is often a 10x win.
    return events.select("customer_id", "event_type")


def pushed_down(events):
    return (events.filter(F.col("event_type") == "purchase")
            .select("event_id", "customer_id", "event_type"))


_is_purchase = udf(lambda t: t == "purchase", BooleanType())


def udf_blocks_pushdown(events):
    # Identical semantics, catastrophically different plan: Catalyst cannot see inside a Python
    # UDF, so it cannot push the predicate to Parquet. Every row is now deserialised, shipped to
    # a Python worker, evaluated, and shipped back -- and whole-stage codegen is broken at that
    # boundary too.
    return (events.filter(_is_purchase(F.col("event_type")))
            .select("event_id", "customer_id", "event_type"))


def aqe_coalesced(orders):
    # 200 configured shuffle partitions, but this aggregate produces ~9 groups. AQE reads the
    # real map-output sizes and merges the tiny post-shuffle partitions, so you get a handful of
    # tasks instead of 200 almost-empty ones. This is why over-provisioning shuffle partitions
    # is safe with AQE on -- and why the old "tune shuffle.partitions per job" ritual mostly died.
    return orders.groupBy("status", "channel").agg(F.sum("amount").alias("revenue"))


def broadcast_forced(items, products):
    dim = products.select("product_id", "category")     # project FIRST: 6 cols -> 2
    # autoBroadcastJoinThreshold = -1 disables the AUTOMATIC decision. An explicit hint is a
    # different mechanism and still applies -- which is how you rescue a join whose size
    # estimate is wrong (compressed Parquet is far bigger in memory than on disk).
    return (items.join(broadcast(dim), "product_id")
            .select("product_id", "category", "quantity"))


ex.column_pruned = column_pruned
ex.pushed_down = pushed_down
ex.udf_blocks_pushdown = udf_blocks_pushdown
ex.aqe_coalesced = aqe_coalesced
ex.broadcast_forced = broadcast_forced

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  1/2. ReadSchema and PushedFilters are the two lines to check first in any plan. They tell you
       how much data physically leaves the disk -- the cheapest optimisation there is.
  3.   The UDF version reads every column value and evaluates in Python. Ladder of alternatives:
       built-in function -> SQL expr -> pandas/Arrow UDF -> mapInPandas -> Scala UDF ->
       (last resort) row-at-a-time Python UDF.
  4.   AQE coalescing operates on ACTUAL post-shuffle sizes, not estimates. It does not help the
       read side (small input files) and does not split a big partition unless skew handling
       kicks in.
  5.   Hints are advisory -- always verify with explain() that the hint was honoured. And know
       the failure mode: broadcasting something genuinely large OOMs the driver first, then
       every executor.
""")
