"""Day 33 — solutions."""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

import exercises.day33_project_feather as ex  # noqa: E402
from src.spark_utils import count_operator  # noqa: E402


def measure_small_query_latency(spark: SparkSession, n_rows: int = 100) -> float:
    t0 = time.perf_counter()
    df = spark.range(n_rows).filter("id % 2 == 0")
    _ = df.count()
    return time.perf_counter() - t0


def verify_single_partition_plan(df: DataFrame) -> bool:
    exchanges = count_operator(df, "Exchange")
    return exchanges == 0


def arrow_cache_concept() -> dict[str, str]:
    return {
        "memory_format": "Arrow",
        "zero_copy_python_read": "true",
        "serde_overhead": "minimal",
    }


def benchmark_planning_vs_execution(spark: SparkSession) -> dict[str, float]:
    df = spark.range(50)
    for i in range(10):
        df = df.filter(f"id >= {i}")

    t0 = time.perf_counter()
    _ = df._jdf.queryExecution().executedPlan().toString()
    plan_time = time.perf_counter() - t0

    t1 = time.perf_counter()
    _ = df.count()
    exec_time = time.perf_counter() - t1

    return {
        "planning_sec": plan_time,
        "execution_sec": exec_time,
    }


ex.measure_small_query_latency = measure_small_query_latency
ex.verify_single_partition_plan = verify_single_partition_plan
ex.arrow_cache_concept = arrow_cache_concept
ex.benchmark_planning_vs_execution = benchmark_planning_vs_execution

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * For small workloads, planning time often exceeds actual execution time.
  * Project Feather bypasses redundant Catalyst passes and unnecessary shuffle barriers.
  * Arrow-native caching stores data in columnar buffers that Python workers read directly.
  * Single-node speedup makes Spark responsive for interactive EDA and test suites.
""")
