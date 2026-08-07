"""Day 07 — Spark anatomy: stages, shuffles, laziness, partition counts.

Run:  python exercises/day07_spark_anatomy.py

Today you are not writing business logic — you are learning to *predict and verify* what Spark
will do. Every task asks you to build a DataFrame with a specific execution shape, and the
checker inspects the physical plan to see whether you got it.

Read the plan yourself as you go:
    from src.spark_utils import explain
    explain(df)                     # mode="formatted" by default

Open http://localhost:4040 while it runs (the script pauses at the end if you pass --ui).
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import count_operator, executed_plan, get_spark, load, partition_sizes, pause  # noqa: E402


def zero_shuffle_pipeline(orders: DataFrame) -> DataFrame:
    """Task 1. COMPLETED orders on 2026-01-05, columns (order_id, customer_id, amount) only.

    Constraint: the physical plan must contain ZERO Exchange nodes — every operation you use
    must be narrow. Think about which of filter/select/withColumn/distinct/orderBy are narrow.
    TODO
    """
    raise NotImplementedError


def one_shuffle_pipeline(orders: DataFrame) -> DataFrame:
    """Task 2. Revenue per status: columns (status, revenue) with revenue = SUM(amount).

    Constraint: exactly ONE Exchange. (An aggregation is one shuffle: partial aggregate on the
    map side, exchange, final aggregate on the reduce side.)
    TODO
    """
    raise NotImplementedError


def two_shuffle_pipeline(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """Task 3. Join orders to the 2026-01-03 customer snapshot on customer_id.

    Columns, in this order: (customer_id, amount, city).

    Constraint: exactly TWO Exchange nodes — and the point of the task is *why two*: a
    sort-merge join must hash-partition BOTH sides on the join key, so one join costs two
    exchanges. (A broadcast join costs zero; the checker disables broadcast so you see the
    sort-merge path.)
    TODO
    """
    raise NotImplementedError


def pruned_scan(orders: DataFrame) -> DataFrame:
    """Task 4. Return a DataFrame whose plan shows PARTITION PRUNING on order_date.

    orders is partitioned by order_date on disk. Filter to a single date such that the plan's
    scan node lists the predicate under `PartitionFilters` (not just `PushedFilters`).
    TODO
    """
    raise NotImplementedError


def repartitioned(orders: DataFrame, n: int) -> DataFrame:
    """Task 5. Return `orders` redistributed into exactly n roughly-equal partitions.

    TODO: pick repartition or coalesce, and be ready to say why the other one is wrong here
    (orders reads as ~10 partitions, and n will be 24 — one of the two cannot go up).
    """
    raise NotImplementedError


def main() -> None:
    header("Day 07 — Spark anatomy")
    spark = get_spark("day07", shuffle_partitions=8)
    orders = load(spark, "orders")
    customers = load(spark, "customers").filter("snapshot_date = '2026-01-03'")

    print(f"  orders reads as {orders.rdd.getNumPartitions()} partitions "
          f"(not 1 per file — Spark packs small files up to maxPartitionBytes)")
    print(f"  events reads as {load(spark, 'events').rdd.getNumPartitions()} partitions "
          f"from 120 files, for the same reason\n")

    def t1():
        df = zero_shuffle_pipeline(orders)
        assert_equal(df.columns, ["order_id", "customer_id", "amount"], "columns")
        assert_equal(count_operator(df, "Exchange"), 0, "Exchange nodes (must be a narrow-only plan)")
        assert_equal(df.count(), orders.filter("status = 'COMPLETED' AND order_date = '2026-01-05'").count(),
                     "row count")

    def t2():
        df = one_shuffle_pipeline(orders)
        assert_equal(sorted(df.columns), ["revenue", "status"], "columns")
        assert_equal(count_operator(df, "Exchange"), 1, "Exchange nodes")
        got = {r["status"]: round(r["revenue"], 2) for r in df.collect()}
        exp = {r["status"]: round(r["revenue"], 2) for r in
               orders.groupBy("status").agg(F.sum("amount").alias("revenue")).collect()}
        assert_equal(got, exp)

    def t3():
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")   # force a sort-merge join
        try:
            df = two_shuffle_pipeline(orders, customers)
            plan = executed_plan(df)
            assert_equal(df.columns, ["customer_id", "amount", "city"], "columns")
            assert_equal(count_operator(df, "Exchange"), 2, "Exchange nodes (one per side of the SMJ)")
            assert_equal("SortMergeJoin" in plan, True, "expected a SortMergeJoin in the plan")
        finally:
            spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10MB")

    def t4():
        plan = executed_plan(pruned_scan(orders))
        assert_equal("PartitionFilters: [" in plan and "order_date" in plan.split("PartitionFilters:")[1][:200],
                     True, "plan must show order_date under PartitionFilters")

    def t5():
        df = repartitioned(orders, 24)
        assert_equal(df.rdd.getNumPartitions(), 24, "partition count")
        sizes = partition_sizes(df)
        spread = max(sizes) / max(min(sizes), 1)
        assert_equal(spread < 1.5, True, f"partitions must be roughly even, got max/min = {spread:.2f}")

    for name, fn in [("1. zero-shuffle (narrow only)", t1), ("2. one-shuffle aggregation", t2),
                     ("3. two-shuffle sort-merge join", t3), ("4. partition pruning", t4),
                     ("5. repartition to 24 even parts", t5)]:
        check(name, fn)

    print("\nRecall: qa/week2.md Day 7 — Q1, Q3, Q4, Q5")
    if "--ui" in sys.argv:
        pause()
    spark.stop()


if __name__ == "__main__":
    main()
