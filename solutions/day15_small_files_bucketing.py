"""Day 15 — solutions."""

from __future__ import annotations

import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import exercises.day15_small_files_bucketing as ex  # noqa: E402


def _files(path):
    return [p for p in Path(path).rglob("*.parquet") if not p.name.startswith((".", "_"))]


def file_stats(path):
    files = _files(path)
    total = sum(f.stat().st_size for f in files)
    return len(files), total, (total / len(files) if files else 0.0)


def compact(spark, src, dst, target_bytes):
    _, total, _ = file_stats(src)
    n = max(1, math.ceil(total / target_bytes))
    # A real OPTIMIZE does exactly this, but transactionally: readers never see the
    # half-rewritten state, and the old files are only dropped at commit.
    spark.read.parquet(src).repartition(n).write.mode("overwrite").parquet(dst)


def make_bucketed(spark, items, products, n_buckets):
    for name in ("b_items", "b_products"):
        spark.sql(f"DROP TABLE IF EXISTS {name}")
    (items.select("order_id", "product_id", "quantity")
     .write.mode("overwrite").bucketBy(n_buckets, "product_id").sortBy("product_id")
     .saveAsTable("b_items"))
    (products.select("product_id", "category")
     .write.mode("overwrite").bucketBy(n_buckets, "product_id").sortBy("product_id")
     .saveAsTable("b_products"))


def bucketed_join(spark):
    # Both tables are already hash-partitioned by product_id into the SAME number of buckets and
    # sorted within each, so the join's required distribution is already satisfied: no Exchange,
    # no Sort. Change the bucket count on either side and the shuffle comes straight back.
    return (spark.table("b_items").join(spark.table("b_products"), "product_id")
            .select("product_id", "category", "quantity"))


def partition_advice(distinct_values, total_rows, avg_row_bytes):
    bytes_per_partition = total_rows * avg_row_bytes / distinct_values
    if distinct_values > 5000:
        return "bucket"
    if bytes_per_partition >= 128 * 1024 ** 2:
        return "partition"
    return "none"


ex.file_stats = file_stats
ex.compact = compact
ex.make_bucketed = make_bucketed
ex.bucketed_join = bucketed_join
ex.partition_advice = partition_advice

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  1. Small files cost three separate things: driver-side listing + footer reads (brutal on S3),
     one task per split with ~4 MB open cost each, and metastore/NameNode metadata.
  2. Compaction is read -> repartition -> write -> atomically swap. Doing it by hand is not
     atomic, which is precisely the argument for Delta/Iceberg.
  3. Bucketing removed the shuffle completely. Its price: both sides must be written by Spark
     with the SAME bucket count on the SAME key, appends add files per bucket (so you still
     need compaction), and a skewed key bakes the skew into one bucket file forever. Worth it
     when the same big-to-big join runs many times a day on a stable key.
  4. Partition columns: low cardinality, actually used in WHERE, >= ~1 GB per partition.
     customer_id as a partition column is the classic career-limiting move — millions of
     directories and a metastore that stops responding. Bucket or cluster instead.
""")
