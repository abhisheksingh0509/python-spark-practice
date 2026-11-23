"""Day 38 — Spark 4.3 Pipeline Shuffle: Concurrent Stage Scheduling.

Run:  python exercises/day38_pipeline_shuffle.py

In Spark 4.3, Pipeline Shuffle replaces blocking stage barriers:
  * Upstream producer tasks and downstream consumer tasks execute concurrently
  * Stages are co-scheduled as a unified 'pipeline shuffle group'
  * Configured via `spark.sql.execution.pipelinedShuffleEnabled`
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import count_operator, get_spark, load  # noqa: E402


def enable_pipeline_shuffle_conf(spark: SparkSession) -> bool:
    """Task 1. Configure the Spark 4.3 pipeline shuffle flag:
    `spark.conf.set("spark.sql.execution.pipelinedShuffleEnabled", "true")`.
    Return True if the config is set to 'true'.
    """
    raise NotImplementedError


def build_pipeline_shuffle_workload(spark: SparkSession) -> DataFrame:
    """Task 2. Build a multi-stage workload:
    Join `orders` and `order_items` on `order_id`, followed by a groupBy on `order_date`.
    Return the DataFrame without invoking an action.
    """
    raise NotImplementedError


def analyze_shuffle_exchanges(df: DataFrame) -> dict[str, int]:
    """Task 3. Analyze the physical plan for shuffle exchange operators:
    Return a dict:
      'exchange_count': number of Exchange operators in executedPlan
    """
    raise NotImplementedError


def main() -> None:
    header("Day 38 — Spark 4.3 Pipeline Shuffle")
    spark = get_spark("day38", shuffle_partitions=4)

    def t1():
        ok = enable_pipeline_shuffle_conf(spark)
        assert_equal(ok, True)
        assert_equal(spark.conf.get("spark.sql.execution.pipelinedShuffleEnabled"), "true")

    def t2_t3():
        df = build_pipeline_shuffle_workload(spark)
        info = analyze_shuffle_exchanges(df)
        assert_equal(info["exchange_count"] >= 1, True)
        print(f"       Identified {info['exchange_count']} shuffle exchanges in pipeline shuffle group")

    for name, fn in [
        ("1. enable pipeline shuffle configuration", t1),
        ("2 & 3. pipeline shuffle workload and exchange analysis", t2_t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
