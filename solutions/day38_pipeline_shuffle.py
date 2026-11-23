"""Day 38 — solutions."""

from __future__ import annotations

import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import exercises.day38_pipeline_shuffle as ex  # noqa: E402
from src.spark_utils import count_operator, load, partition_sizes  # noqa: E402


def build_skewed_shuffle_pipeline(spark: SparkSession) -> DataFrame:
    events = load(spark, "events")
    customers = load(spark, "customers").dropDuplicates(["customer_id"])
    return (
        events.join(customers, "customer_id")
        .groupBy("city")
        .agg(F.count("event_id").alias("n_events"))
    )


def measure_partition_skew_distribution(df: DataFrame) -> dict[str, int]:
    sizes = partition_sizes(df)
    max_rows = max(sizes) if sizes else 0
    med_rows = int(statistics.median(sizes)) if sizes else 1
    ratio = int(max_rows / med_rows) if med_rows else 1
    return {
        "max_partition_rows": max_rows,
        "median_partition_rows": med_rows,
        "skew_ratio": ratio,
    }


def compare_blocking_vs_pipelined_shuffle(spark: SparkSession) -> dict[str, float]:
    orders = load(spark, "orders").limit(20000)
    items = load(spark, "order_items").limit(40000)

    # 1. Blocking shuffle
    spark.conf.set("spark.sql.execution.pipelinedShuffleEnabled", "false")
    t0 = time.perf_counter()
    _ = orders.join(items, "order_id").groupBy("order_date").agg(F.sum("quantity")).collect()
    b_ms = (time.perf_counter() - t0) * 1000

    # 2. Pipeline shuffle
    spark.conf.set("spark.sql.execution.pipelinedShuffleEnabled", "true")
    t1 = time.perf_counter()
    _ = orders.join(items, "order_id").groupBy("order_date").agg(F.sum("quantity")).collect()
    p_ms = (time.perf_counter() - t1) * 1000

    return {
        "blocking_ms": b_ms,
        "pipelined_ms": p_ms,
    }


ex.build_skewed_shuffle_pipeline = build_skewed_shuffle_pipeline
ex.measure_partition_skew_distribution = measure_partition_skew_distribution
ex.compare_blocking_vs_pipelined_shuffle = compare_blocking_vs_pipelined_shuffle

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * In blocking shuffle: Stage 1 must completely finish and write partition blocks to disk
    before Stage 2 tasks are scheduled.
  * Look at Task 2: on a skewed key like customer 'C0000007', one reducer task receives
    a disproportionate amount of shuffle data, creating a long-tail straggler task.
  * In Spark 4.3 Pipeline Shuffle, stages run concurrently in a 'Pipeline Shuffle Group',
    allowing reducers to start consuming map outputs as they become available.
""")
