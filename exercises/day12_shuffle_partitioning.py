"""Day 12 — Shuffle, partitioning, and what actually lands on disk.

Run:  python exercises/day12_shuffle_partitioning.py

This one writes files into data/_scratch/ so you can count them. Delete that folder any time.
The gap between "in-memory partitions" and "files on disk" is where most small-file disasters
are born.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import DATA_DIR, get_spark, load, partition_sizes  # noqa: E402

SCRATCH = DATA_DIR / "_scratch"


def resize(df: DataFrame, n: int, allow_shuffle: bool) -> DataFrame:
    """Task 1. Return `df` with exactly n partitions.

    allow_shuffle=True  -> you may pay a full shuffle and must get EVEN partitions
    allow_shuffle=False -> no shuffle allowed; n will always be <= the current count
    TODO: one of repartition/coalesce for each case. Know which one can only go down, and
    which one propagates its parallelism upstream.
    """
    raise NotImplementedError


def colocate(df: DataFrame, col: str, n: int) -> DataFrame:
    """Task 2. Redistribute so every row sharing a value of `col` lands in ONE partition.

    TODO: hash partitioning on the column. This is the precondition for a shuffle-free
    per-key operation, and for writing one file per key.
    """
    raise NotImplementedError


def write_one_file_per_date(orders: DataFrame, path: str) -> None:
    """Task 3. Write `orders` partitioned by order_date with EXACTLY ONE data file per date.

    Naively, N in-memory partitions x M dates can produce N*M files. Fix it before the write.
    TODO
    """
    raise NotImplementedError


def write_capped(orders: DataFrame, path: str, max_rows: int) -> None:
    """Task 4. Write `orders` (unpartitioned) so that NO output file holds more than
    `max_rows` rows.

    TODO: there is a writer option for exactly this. It is the guard against one enormous file
    when a single partition is huge, and it makes file sizes predictable without a shuffle.
    """
    raise NotImplementedError


def skew_ratio(events: DataFrame, col: str, n: int) -> float:
    """Task 5. Hash-partition `events` by `col` into n partitions and return
    max(rows per partition) / median(rows per partition).

    TODO: use src.spark_utils.partition_sizes. On events.customer_id this number will be large,
    because 40% of rows share one customer_id — that is the whole point of Day 13.
    """
    raise NotImplementedError


def _data_files(path: Path) -> list[Path]:
    return [p for p in path.rglob("*.parquet") if not p.name.startswith((".", "_"))]


def main() -> None:
    header("Day 12 — Shuffle & partitioning")
    spark = get_spark("day12", shuffle_partitions=8)
    orders, events = load(spark, "orders"), load(spark, "events")
    if SCRATCH.exists():
        shutil.rmtree(SCRATCH)

    def t1():
        up = resize(orders, 24, allow_shuffle=True)
        assert_equal(up.rdd.getNumPartitions(), 24, "partition count (up)")
        sizes = partition_sizes(up)
        assert_equal(max(sizes) / max(min(sizes), 1) < 1.5, True, "repartition must give even sizes")
        down = resize(orders, 3, allow_shuffle=False)
        assert_equal(down.rdd.getNumPartitions(), 3, "partition count (down, no shuffle)")
        assert_equal(down.count(), orders.count(), "no rows lost")

    def t2():
        df = colocate(orders, "order_date", 16)
        # for each partition, collect the set of dates; each date must appear in exactly one
        per_part = (df.withColumn("_pid", F.spark_partition_id())
                    .groupBy("order_date").agg(F.countDistinct("_pid").alias("parts")))
        assert_equal(per_part.filter("parts > 1").count(), 0,
                     "every order_date must live in exactly one partition")

    def t3():
        path = SCRATCH / "by_date"
        write_one_file_per_date(orders, str(path))
        n_dates = orders.select("order_date").distinct().count()
        files = _data_files(path)
        assert_equal(len(files), n_dates, f"one file per date ({n_dates} dates)")
        assert_equal(spark.read.parquet(str(path)).count(), orders.count(), "no rows lost")

    def t4():
        path = SCRATCH / "capped"
        write_capped(orders, str(path), 20_000)
        # one job, not one per file: group by input_file_name() to get rows-per-file
        stats = (spark.read.parquet(str(path))
                 .groupBy(F.input_file_name().alias("f")).count()
                 .agg(F.max("count").alias("mx"), F.sum("count").alias("tot")).first())
        assert_equal(stats["mx"] <= 20_000, True, f"largest file has {stats['mx']} rows, cap was 20000")
        assert_equal(stats["tot"], orders.count(), "no rows lost")

    def t5():
        ratio = skew_ratio(events, "customer_id", 16)
        assert_equal(ratio > 3, True,
                     f"expected heavy skew on customer_id, got max/median = {ratio:.2f}")
        even = skew_ratio(events, "event_id", 16)
        assert_equal(even < 1.5, True,
                     f"event_id is a uuid-like key and should be even, got {even:.2f}")

    for name, fn in [("1. repartition vs coalesce", t1), ("2. co-locate by key", t2),
                     ("3. one file per date partition", t3), ("4. maxRecordsPerFile", t4),
                     ("5. measure skew per partition", t5)]:
        check(name, fn)

    print("\nRecall: qa/week2.md Day 12 — Q1, Q3, Q5, Q7")
    spark.stop()


if __name__ == "__main__":
    main()
