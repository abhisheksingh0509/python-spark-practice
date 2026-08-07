"""Day 15 — Small files, compaction, bucketing, partition-column design.

Run:  python exercises/day15_small_files_bucketing.py

`data/events` was written as 120 tiny files on purpose. Today you measure the damage, compact
it, and then eliminate a join's shuffle entirely with bucketing.

Creates managed tables in data/warehouse/ and writes to data/_scratch/. Both are disposable.
"""

from __future__ import annotations

import math
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import DATA_DIR, count_operator, executed_plan, get_spark, load, path as dpath  # noqa: E402

SCRATCH = DATA_DIR / "_scratch" / "day15"


def file_stats(path: str) -> tuple[int, int, float]:
    """Task 1. Return (file_count, total_bytes, avg_bytes) for the Parquet data files under
    `path`. Ignore hidden/_SUCCESS files.

    TODO: plain pathlib. The point is that you should be able to answer "how many files does
    this table have and how big are they" in one command — it is the first question in any
    small-files incident.
    """
    raise NotImplementedError


def compact(spark: SparkSession, src: str, dst: str, target_bytes: int) -> None:
    """Task 2. Rewrite `src` into `dst` with files of roughly `target_bytes` each.

    TODO: compute the file count from the total size (ceil, minimum 1) and repartition to it
    before writing. Real engines do this transactionally (OPTIMIZE / rewriteDataFiles); here
    you are writing the same logic by hand.
    """
    raise NotImplementedError


def make_bucketed(spark: SparkSession, items: DataFrame, products: DataFrame, n_buckets: int) -> None:
    """Task 3a. Write two MANAGED tables `b_items` and `b_products`, both bucketed on
    product_id into `n_buckets` buckets and sorted by it.

    b_items:    order_id, product_id, quantity
    b_products: product_id, category
    TODO: .bucketBy(n, "product_id").sortBy("product_id").saveAsTable(...) — bucketing requires
    saveAsTable (it is metastore metadata), not .parquet(path).
    """
    raise NotImplementedError


def bucketed_join(spark: SparkSession) -> DataFrame:
    """Task 3b. Join the two bucketed tables on product_id and return
    (product_id, category, quantity).

    The checker disables broadcast and then asserts the plan has ZERO Exchange nodes: both
    sides are already hash-partitioned identically, so Spark skips the shuffle entirely.
    TODO
    """
    raise NotImplementedError


def partition_advice(distinct_values: int, total_rows: int, avg_row_bytes: int) -> str:
    """Task 4. A reviewable heuristic for "should this column be a partition column?".

    Return exactly one of:
      "partition"  — good candidate
      "bucket"     — too high-cardinality to partition, but fine to bucket/cluster
      "none"       — do not physically organise by this column

    Rules (use these exactly):
      * bytes_per_partition = total_rows * avg_row_bytes / distinct_values
      * "partition" when distinct_values <= 5000 AND bytes_per_partition >= 128 * 1024**2
      * "bucket"    when distinct_values > 5000
      * "none"      otherwise (low cardinality but the partitions would be tiny)
    TODO
    """
    raise NotImplementedError


def main() -> None:
    header("Day 15 — Small files, compaction, bucketing")
    spark = get_spark("day15", shuffle_partitions=8)
    items, products = load(spark, "order_items"), load(spark, "products")
    if SCRATCH.exists():
        shutil.rmtree(SCRATCH)

    # The session catalog is in-memory, so a managed table's directory can outlive its catalog
    # entry between runs. DROP TABLE alone then fails with LOCATION_ALREADY_EXISTS — clear both.
    for tbl in ("b_items", "b_products"):
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")
        loc = DATA_DIR / "warehouse" / tbl
        if loc.exists():
            shutil.rmtree(loc)

    def t1():
        n, total, avg = file_stats(dpath("events"))
        assert_equal(n, 120, "events was written as 120 tiny files on purpose")
        assert_equal(avg < 1_000_000, True, f"avg file size {avg:,.0f} B — far below the 128 MB target")
        print(f"       events/: {n} files, {total/1e6:.1f} MB total, {avg/1024:.0f} KB average")

    def t2():
        dst = str(SCRATCH / "events_compacted")
        compact(spark, dpath("events"), dst, target_bytes=8 * 1024 * 1024)
        n_new, total_new, avg_new = file_stats(dst)
        n_old, total_old, _ = file_stats(dpath("events"))
        assert_equal(n_new < n_old, True, f"compaction must reduce file count: {n_old} -> {n_new}")
        assert_equal(spark.read.parquet(dst).count(), spark.read.parquet(dpath("events")).count(),
                     "compaction must not lose a single row")
        print(f"       {n_old} files -> {n_new} files, avg {avg_new/1e6:.1f} MB")

    def t3():
        make_bucketed(spark, items, products, 8)
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        try:
            df = bucketed_join(spark)
            assert_equal(df.columns, ["product_id", "category", "quantity"], "columns")
            assert_equal(count_operator(df, "Exchange"), 0,
                         "bucketed + co-partitioned => the join needs NO shuffle")
            assert_equal("SortMergeJoin" in executed_plan(df), True, "still a sort-merge join, just shuffle-free")
            assert_equal(df.count(), items.join(products.select("product_id", "category"),
                                                "product_id").count(), "same result")
        finally:
            spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10MB")

    def t4():
        gb = 1024 ** 3
        cases = [
            # (distinct, rows, row_bytes, expected)
            (365, 2_000_000_000, 200, "partition"),      # order_date on a big fact table
            (5_000_000, 2_000_000_000, 200, "bucket"),   # customer_id — never a partition column
            (365, 100_000, 200, "none"),                 # tiny table: partitioning is pure overhead
            (6, 2_000_000_000, 200, "partition"),        # category on a big table
        ]
        for distinct, rows, rb, want in cases:
            got = partition_advice(distinct, rows, rb)
            assert_equal(got, want, f"advice for distinct={distinct:,} rows={rows:,}")

    for name, fn in [("1. measure the small-files problem", t1), ("2. compact", t2),
                     ("3. bucketed shuffle-free join", t3), ("4. partition column heuristic", t4)]:
        check(name, fn)

    print("\nRecall: qa/week3.md Day 15 — Q1, Q2, Q4, Q5")
    spark.stop()


if __name__ == "__main__":
    main()
