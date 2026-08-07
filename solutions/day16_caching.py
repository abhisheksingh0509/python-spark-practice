"""Day 16 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.functions import udf  # noqa: E402
from pyspark.sql.types import StringType  # noqa: E402
from pyspark.storagelevel import StorageLevel  # noqa: E402

import exercises.day16_caching as ex  # noqa: E402


def cache_narrow(orders):
    df = (orders.filter("status = 'COMPLETED'")
          .select("order_id", "customer_id", "order_date", "amount")
          .persist(StorageLevel.MEMORY_AND_DISK))
    # cache() is LAZY -- nothing is stored until an action materialises it. Triggering it here
    # means the cost is paid once, deliberately, instead of surprising the first real consumer.
    df.count()
    return df


def reads_from_cache(cached):
    return cached.groupBy("order_date").agg(F.sum("amount").alias("revenue"))


def lookup_with_broadcast(spark, orders, mapping):
    bcast = spark.sparkContext.broadcast(mapping)   # shipped once per executor, not per task
    label = udf(lambda c: bcast.value.get(c, "Unknown"), StringType())
    return orders.select("order_id", "channel", label(F.col("channel")).alias("channel_label"))


def count_nulls_with_accumulator(spark, orders):
    acc = spark.sparkContext.accumulator(0)

    def bump(row):
        if row["customer_id"] is None:
            acc.add(1)

    orders.select("customer_id").foreach(bump)      # accumulators only update inside ACTIONS
    df_val = orders.filter("customer_id IS NULL").count()
    return acc.value, df_val


def truncate_lineage(orders):
    df = orders.select("order_id", "amount")
    for i in range(30):
        df = df.withColumn(f"c{i}", F.col("amount") + F.lit(i)).filter(F.col(f"c{i}") > -1)
    before = len(df._jdf.queryExecution().logical().toString().split("\n"))
    cut = df.localCheckpoint(eager=True)            # materialise + forget how we got here
    after = len(cut._jdf.queryExecution().logical().toString().split("\n"))
    return before, after


ex.cache_narrow = cache_narrow
ex.reads_from_cache = reads_from_cache
ex.lookup_with_broadcast = lookup_with_broadcast
ex.count_nulls_with_accumulator = count_nulls_with_accumulator
ex.truncate_lineage = truncate_lineage

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  1. Cache the PROJECTED, FILTERED frame. Caching the wide source and selecting afterwards
     wastes memory and blocks pushdown into the cached scan. And cache() being lazy means an
     uncached-looking first run is normal -- trigger it if you care when the cost lands.
  2. Only cache what is read by MORE THAN ONE action. A single-use cache is pure overhead, and
     a large one evicts execution memory and causes spill -- caching can make a job slower.
  3. A broadcast VARIABLE (ship a Python object once per executor) is not a broadcast JOIN
     (a Catalyst strategy). Know both names and the difference.
  4. The accumulator agreed with the DataFrame count here because nothing was retried. Under a
     task retry or speculative execution it can double-count, and updates inside
     transformations may be counted again if a stage is recomputed. Monitoring only -- never a
     business number.
  5. cache keeps lineage (a lost block is recomputed); checkpoint TRUNCATES lineage. You need
     the truncation for long iterative loops where the plan itself becomes the bottleneck.
     In batch pipelines, writing the intermediate to a table does the same job and is debuggable.
""")
