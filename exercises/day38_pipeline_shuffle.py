"""Day 38 — Spark 4.3 Pipeline Shuffle: Stage Scheduling & Shuffle Skew Analysis.

Run:  python exercises/day38_pipeline_shuffle.py

Pipelined Shuffle vs Classical Blocking Shuffle on skewed data:
  * Joining `events` (skewed on customer 'C0000007') with `customers`
  * Inspecting shuffle read/write byte distribution across partitions via `glom()`
  * Measuring partition row skew: max partition vs median partition
  * Pipeline Shuffle concurrent stage group execution
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import count_operator, get_spark, load, partition_sizes  # noqa: E402


def build_skewed_shuffle_pipeline(spark: SparkSession) -> DataFrame:
    """Task 1. Build a heavy multi-stage shuffle query:
    Join `events` (1M rows, heavily skewed) with `customers` on `customer_id`,
    followed by an aggregation counting events per `city`.
    Return the DataFrame (do not call an action yet).
    """
    raise NotImplementedError


def measure_partition_skew_distribution(df: DataFrame) -> dict[str, int]:
    """Task 2. Measure shuffle partition row distribution across tasks.

    TODO:
      - Repartition the joined dataset on `customer_id` across 8 partitions.
      - Measure rows per partition using `partition_sizes(df)` or `rdd.glom().map(len).collect()`.
      - Calculate:
        'max_partition_rows': max rows in any single partition
        'median_partition_rows': median rows across partitions
        'skew_ratio': int(max_rows / median_rows)
    Notice how one partition is massive because of the heavy skewed key!
    """
    raise NotImplementedError


def compare_blocking_vs_pipelined_shuffle(spark: SparkSession) -> dict[str, float]:
    """Task 3. Benchmark execution latency with Pipeline Shuffle enabled vs disabled.

    TODO:
      - Run multi-stage join query with `spark.conf.set("spark.sql.execution.pipelinedShuffleEnabled", "false")`
      - Run same query with `spark.conf.set("spark.sql.execution.pipelinedShuffleEnabled", "true")`
    Return dict: {'blocking_ms': float, 'pipelined_ms': float}
    """
    raise NotImplementedError


def main() -> None:
    header("Day 38 — Spark 4.3 Pipeline Shuffle & Skew Analysis")
    spark = get_spark("day38", shuffle_partitions=8)

    def t1():
        q = build_skewed_shuffle_pipeline(spark)
        exchanges = count_operator(q, "Exchange")
        assert_equal(exchanges >= 1, True, "Must contain shuffle exchanges")
        print(f"       Multi-stage query constructed with {exchanges} shuffle Exchange operators.")

    def t2():
        events = load(spark, "events")
        repart = events.repartition(8, "customer_id")
        dist = measure_partition_skew_distribution(repart)
        assert_equal(dist["max_partition_rows"] > dist["median_partition_rows"] * 2, True)
        print(f"       Partition Distribution: Max={dist['max_partition_rows']:,} rows | Median={dist['median_partition_rows']:,} rows")
        print(f"       Skew Ratio: {dist['skew_ratio']}x between heaviest and typical partition!")

    def t3():
        res = compare_blocking_vs_pipelined_shuffle(spark)
        assert_equal(res["blocking_ms"] > 0, True)
        assert_equal(res["pipelined_ms"] > 0, True)
        print(f"       Blocking Shuffle: {res['blocking_ms']:.1f}ms | Pipeline Shuffle: {res['pipelined_ms']:.1f}ms")

    for name, fn in [
        ("1. build multi-stage shuffle pipeline", t1),
        ("2. measure shuffle partition row skew distribution", t2),
        ("3. benchmark blocking vs pipelined shuffle latency", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
