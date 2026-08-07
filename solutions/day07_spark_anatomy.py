"""Day 07 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

import exercises.day07_spark_anatomy as ex  # noqa: E402


def zero_shuffle_pipeline(orders):
    # filter + select are both narrow: each output partition comes from exactly one input
    # partition, so the whole thing is pipelined into a single stage with no Exchange.
    return (orders
            .filter((F.col("status") == "COMPLETED") & (F.col("order_date") == "2026-01-05"))
            .select("order_id", "customer_id", "amount"))


def one_shuffle_pipeline(orders):
    # groupBy -> partial HashAggregate, Exchange hashpartitioning(status), final HashAggregate.
    # One shuffle, and the map-side partial aggregate is why this is cheap: only one row per
    # (status, partition) crosses the network.
    return orders.groupBy("status").agg(F.sum("amount").alias("revenue"))


def two_shuffle_pipeline(orders, customers):
    # ONE join, TWO exchanges: a sort-merge join hash-partitions both sides on customer_id so
    # matching keys land in the same reduce partition, then sorts each side and merges.
    # Broadcasting the (small) customer side instead would remove both exchanges entirely --
    # which is exactly why "prune the dimension until it fits the broadcast threshold" is the
    # highest-leverage join optimisation there is.
    return (orders.join(customers, "customer_id")
            .select("customer_id", "amount", "city"))


def pruned_scan(orders):
    # order_date is the DISK partition column, so this predicate is resolved at planning time
    # by listing only one directory -- it appears under PartitionFilters, not PushedFilters.
    return orders.filter(F.col("order_date") == "2026-01-05").select("order_id", "amount")


def repartitioned(orders, n):
    # coalesce cannot increase the partition count (10 -> 24 would be a no-op) and produces
    # uneven partitions even when it can. repartition does a full shuffle and gives even sizes.
    return orders.repartition(n)


ex.zero_shuffle_pipeline = zero_shuffle_pipeline
ex.one_shuffle_pipeline = one_shuffle_pipeline
ex.two_shuffle_pipeline = two_shuffle_pipeline
ex.pruned_scan = pruned_scan
ex.repartitioned = repartitioned

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * 120 event files became 10 read partitions: Spark packs files into splits of
    min(maxPartitionBytes=128MB, max(openCostInBytes=4MB, totalBytes/defaultParallelism)).
    So file count does NOT equal task count -- but 120 files still cost 120 footer reads and,
    on S3, 120 round-trips before a single row is read.
  * Count Exchanges to count shuffles. That single habit explains most "why is this slow".
  * PartitionFilters (skip whole directories, decided at plan time) is a completely different
    and much bigger win than PushedFilters (skip row groups inside a file, at read time).
  * repartition vs coalesce: coalesce is narrow and cheap but only goes down and leaves skew;
    worse, it propagates upstream, so .map(expensive).coalesce(1) runs the expensive part with
    parallelism 1.
  * Re-run with --ui and open http://localhost:4040 -> SQL tab to see these plans annotated
    with real row counts and shuffle bytes. The plan says intent; the UI says cost.
""")
