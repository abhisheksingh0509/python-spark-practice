"""Day 12 — solutions."""

from __future__ import annotations

import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

import exercises.day12_shuffle_partitioning as ex  # noqa: E402
from src.spark_utils import partition_sizes  # noqa: E402


def resize(df, n, allow_shuffle):
    if allow_shuffle:
        return df.repartition(n)      # full shuffle, even partitions, can go up or down
    # coalesce: narrow, no shuffle, only downward, uneven results -- and it propagates upstream,
    # so df.map(expensive).coalesce(1) runs the expensive part with parallelism 1.
    return df.coalesce(n)


def colocate(df, col, n):
    return df.repartition(n, F.col(col))     # hash(col) % n -> all rows of a key together


def write_one_file_per_date(orders, path):
    # Without this repartition, EACH of the in-memory partitions writes its own file for EVERY
    # date it happens to contain: 10 partitions x 14 dates = up to 140 files instead of 14.
    (orders.repartition("order_date")
     .write.mode("overwrite").partitionBy("order_date").parquet(path))


def write_capped(orders, path, max_rows):
    # Rolls a new file every max_rows rows. The guard against one enormous file on a skewed
    # write, and it needs no shuffle.
    orders.write.mode("overwrite").option("maxRecordsPerFile", max_rows).parquet(path)


def skew_ratio(events, col, n):
    sizes = partition_sizes(events.repartition(n, F.col(col)))
    return max(sizes) / max(statistics.median(sizes), 1)


ex.resize = resize
ex.colocate = colocate
ex.write_one_file_per_date = write_one_file_per_date
ex.write_capped = write_capped
ex.skew_ratio = skew_ratio

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  1. repartition = shuffle, even, any direction. coalesce = no shuffle, down only, uneven, and
     it constrains the parallelism of everything upstream of it.
  2. repartition(n, col) is the precondition for both shuffle-free per-key work and sane file
     layouts. It is also how you deliberately co-locate before a bucketed write.
  3. The N-partitions x M-values file explosion is the single most common way teams create a
     small-files problem. repartition(partition_col) immediately before the write fixes it.
  4. maxRecordsPerFile + repartition(partition_col) together give you predictable file sizes
     without hand-tuning partition counts per job.
  5. max/median task size IS your skew metric. Measure it before and after any fix, and quote
     it in interviews -- "max/median went from 92x to 1.8x" is a diagnosis, "it felt slow"
     is not.
""")
