"""Day 13 — solutions."""

from __future__ import annotations

import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

import exercises.day13_skew as ex  # noqa: E402
from src.spark_utils import partition_sizes  # noqa: E402


def hot_keys(events, col, min_share):
    total = events.count()
    rows = (events.groupBy(col).count()
            .filter(F.col("count") >= min_share * total)
            .orderBy(F.col("count").desc())
            .collect())
    return [r[col] for r in rows]


def salted_count(events, n_salt):
    # Stage 1: the hot key is spread across n_salt partitions, so no single task gets 40% of
    # the rows. Stage 2 re-aggregates the (already tiny) partials.
    stage1 = (events
              .withColumn("_salt", (F.rand(7) * n_salt).cast("int"))
              .groupBy("customer_id", "_salt")
              .agg(F.count(F.lit(1)).alias("partial")))
    return stage1.groupBy("customer_id").agg(F.sum("partial").cast("long").alias("n"))


def salted_join(events, customers, n_salt):
    big = events.withColumn("_salt", (F.rand(11) * n_salt).cast("int"))
    # The small side must be replicated across EVERY salt value, otherwise salted rows find no
    # match. That n_salt-fold replication is the cost of salting, and why you keep n_salt as
    # small as it can be -- and why you prefer to salt only the hot keys in a real job.
    small = customers.withColumn(
        "_salt", F.explode(F.array(*[F.lit(i) for i in range(n_salt)])))
    return (big.join(small, ["customer_id", "_salt"])
            .select("event_id", "customer_id", "city"))


def isolate_hot(events, customers, hot):
    is_hot = F.col("customer_id").isin(hot)
    hot_rows = (events.filter(is_hot)
                .select("event_id", "customer_id", F.lit("GUEST").alias("city")))
    # The cold side is now skew-free, so a normal join is fine -- no salting, no replication.
    cold_rows = (events.filter(~is_hot | F.col("customer_id").isNull())
                 .join(customers, "customer_id")
                 .select("event_id", "customer_id", "city"))
    return hot_rows.unionByName(cold_rows)


def skew_metrics(df, col, n):
    sizes = partition_sizes(df.repartition(n, F.col(col)))
    med = max(statistics.median(sizes), 1)
    mean = max(statistics.mean(sizes), 1)
    return max(sizes) / med, max(sizes) / mean


ex.hot_keys = hot_keys
ex.salted_count = salted_count
ex.salted_join = salted_join
ex.isolate_hot = isolate_hot
ex.skew_metrics = skew_metrics

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  1. Always start from evidence: top keys by count, and their share. "It felt slow" is not a
     diagnosis; "one key holds 40% of rows and one task read 12 GB" is.
  2. Two-stage salting works for associative aggregates only. For exact count(distinct),
     dedup on (key, value) first; for percentiles, use a sketch.
  3. Salting a JOIN costs n_salt-fold replication of the small side. Salt only the hot keys
     (CASE WHEN key IN (hot) THEN salted ELSE key END) so the other 99% pay nothing.
  4. The best fix is usually semantic. The guest bucket has no customer row to look up, so
     joining it was the bug -- routing it separately removes the skew AND the work.
  5. AQE skew join splits oversized post-shuffle partitions automatically, but only for JOINS,
     only above both thresholds, and never for windows or aggregations. Know its limits.
""")
