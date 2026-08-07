"""Day 16 — Caching, persistence, checkpointing, broadcast variables, accumulators.

Run:  python exercises/day16_caching.py

The theme is knowing when NOT to cache, and knowing that an accumulator is a monitoring tool,
not a source of truth.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402
from pyspark.storagelevel import StorageLevel  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import executed_plan, get_spark, load  # noqa: E402


def cache_narrow(orders: DataFrame) -> DataFrame:
    """Task 1. Return a CACHED and already-materialised DataFrame holding only what a
    downstream multi-use consumer needs: COMPLETED orders, columns
    (order_id, customer_id, order_date, amount).

    Two things the checker looks for:
      * the cached plan is the NARROW one — project and filter BEFORE caching, never cache the
        wide frame and select afterwards
      * it is materialised, not merely marked (cache() is lazy)
    TODO
    """
    raise NotImplementedError


def reads_from_cache(cached: DataFrame) -> DataFrame:
    """Task 2. Derive revenue per order_date FROM the cached frame, so the plan shows an
    InMemoryTableScan instead of a FileScan.

    Return (order_date, revenue).
    TODO
    """
    raise NotImplementedError


def lookup_with_broadcast(spark: SparkSession, orders: DataFrame, mapping: dict[str, str]) -> DataFrame:
    """Task 3. Map `channel` to a display label using `mapping`, shipped to executors ONCE as a
    broadcast variable rather than being serialised into every task closure.

    Return (order_id, channel, channel_label).
    TODO: sc.broadcast(mapping), then read bcast.value inside the UDF. (In real code you would
    prefer a join or a CASE expression — the point here is knowing the mechanism and that a
    broadcast variable is a different thing from a broadcast join.)
    """
    raise NotImplementedError


def count_nulls_with_accumulator(spark: SparkSession, orders: DataFrame) -> tuple[int, int]:
    """Task 4. Return (accumulator_value, dataframe_count) for rows with a NULL customer_id.

    Drive the accumulator from a foreach/foreachPartition action, then compute the same number
    as a plain DataFrame aggregate. They should agree here — but be ready to explain why you
    would never trust the accumulator for a business number.
    TODO
    """
    raise NotImplementedError


def truncate_lineage(orders: DataFrame) -> tuple[int, int]:
    """Task 5. Build a deliberately long lineage (e.g. 30 chained withColumn/filter steps),
    then cut it with a local checkpoint. Return (plan_lines_before, plan_lines_after).

    TODO: localCheckpoint(eager=True) materialises and truncates lineage without writing to
    reliable storage. The after-plan should be dramatically shorter.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 16 — Caching & friends")
    spark = get_spark("day16", shuffle_partitions=8)
    orders = load(spark, "orders")

    cached_holder = {}

    def t1():
        df = cache_narrow(orders)
        cached_holder["df"] = df
        assert_equal(df.columns, ["order_id", "customer_id", "order_date", "amount"], "columns")
        assert_equal(df.storageLevel != StorageLevel(False, False, False, False, 1), True,
                     "frame must be persisted")
        assert_equal(df.count(), orders.filter("status = 'COMPLETED'").count(), "row count")
        assert_equal(df.storageLevel.useMemory, True, "expected a memory-backed storage level")

    def t2():
        df = reads_from_cache(cached_holder["df"])
        plan = executed_plan(df)
        assert_equal("InMemoryTableScan" in plan or "InMemoryRelation" in plan, True,
                     "the derived plan must read from the cache, not re-scan Parquet")
        exp = {r["order_date"]: round(r["revenue"] or 0, 2) for r in
               orders.filter("status = 'COMPLETED'").groupBy("order_date")
               .agg(F.sum("amount").alias("revenue")).collect()}
        got = {r["order_date"]: round(r["revenue"] or 0, 2) for r in df.collect()}
        assert_equal(got, exp)

    def t3():
        mapping = {"web": "Website", "mobile": "Mobile App", "store": "Retail Store"}
        df = lookup_with_broadcast(spark, orders, mapping)
        assert_equal(df.columns, ["order_id", "channel", "channel_label"], "columns")
        pairs = {(r["channel"], r["channel_label"]) for r in df.select("channel", "channel_label").distinct().collect()}
        assert_equal(pairs, {(k, v) for k, v in mapping.items()})

    def t4():
        acc_val, df_val = count_nulls_with_accumulator(spark, orders)
        exp = orders.filter("customer_id IS NULL").count()
        assert_equal(df_val, exp, "DataFrame count")
        assert_equal(acc_val, exp, "accumulator value (agrees here — no retries happened)")

    def t5():
        before, after = truncate_lineage(orders)
        assert_equal(before > after, True, f"checkpoint must shorten the plan: {before} -> {after}")
        print(f"       plan lines: {before} before, {after} after localCheckpoint")

    for name, fn in [("1. cache the narrow frame", t1), ("2. read from the cache", t2),
                     ("3. broadcast variable", t3), ("4. accumulator", t4),
                     ("5. truncate lineage", t5)]:
        check(name, fn)

    if "df" in cached_holder:
        cached_holder["df"].unpersist()
    print("\nRecall: qa/week3.md Day 16 — Q1, Q2, Q4, Q6")
    spark.stop()


if __name__ == "__main__":
    main()
