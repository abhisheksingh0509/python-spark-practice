"""Day 33 — solutions."""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import exercises.day33_project_feather as ex  # noqa: E402
from src.spark_utils import count_operator, load  # noqa: E402


def measure_catalyst_planning_tax(spark: SparkSession, chain_length: int = 15) -> dict[str, float]:
    products = load(spark, "products")

    df = products
    for i in range(chain_length):
        df = df.filter(F.col("unit_price") >= i * 0.5)

    # 1. Measure planning
    t0 = time.perf_counter()
    _ = df._jdf.queryExecution().optimizedPlan()
    plan_ms = (time.perf_counter() - t0) * 1000

    # 2. Measure execution
    t1 = time.perf_counter()
    _ = df.count()
    exec_ms = (time.perf_counter() - t1) * 1000

    ratio = plan_ms / (plan_ms + exec_ms) if (plan_ms + exec_ms) else 0.0

    return {
        "planning_ms": plan_ms,
        "execution_ms": exec_ms,
        "planning_ratio": ratio,
    }


def eliminate_unnecessary_shuffles(spark: SparkSession) -> tuple[DataFrame, int]:
    products = load(spark, "products")
    # Tiny lookup table
    tax_categories = spark.createDataFrame(
        [("ELECTRONICS", 0.08), ("FURNITURE", 0.05), ("APPAREL", 0.04)],
        ["category", "tax_rate"],
    )

    # Force broadcast join to eliminate shuffle exchanges entirely
    joined = products.join(F.broadcast(tax_categories), "category")
    exchanges = count_operator(joined, "Exchange")
    return joined, exchanges


def benchmark_arrow_cache_vs_uncached(orders: DataFrame) -> dict[str, float]:
    sample = orders.limit(10000)

    # Uncached runs
    times_uncached = []
    for _ in range(3):
        t0 = time.perf_counter()
        _ = sample.groupBy("order_date").agg(F.sum("amount"), F.count("order_id")).collect()
        times_uncached.append((time.perf_counter() - t0) * 1000)

    # Cache and warm up
    sample.cache()
    _ = sample.count()

    # Cached runs
    times_cached = []
    for _ in range(3):
        t0 = time.perf_counter()
        _ = sample.groupBy("order_date").agg(F.sum("amount"), F.count("order_id")).collect()
        times_cached.append((time.perf_counter() - t0) * 1000)

    sample.unpersist()

    avg_uncached = sum(times_uncached) / len(times_uncached)
    avg_cached = sum(times_cached) / len(times_cached)
    speedup = avg_uncached / avg_cached if avg_cached else 1.0

    return {
        "uncached_ms": avg_uncached,
        "cached_ms": avg_cached,
        "speedup": speedup,
    }


ex.measure_catalyst_planning_tax = measure_catalyst_planning_tax
ex.eliminate_unnecessary_shuffles = eliminate_unnecessary_shuffles
ex.benchmark_arrow_cache_vs_uncached = benchmark_arrow_cache_vs_uncached

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Project Feather targets the latency bottlenecks that make Spark feel slow compared to DuckDB:
    1. Catalyst Rule Evaluation: Catalyst applies dozens of optimization rules iteratively until
       reaching a fixed point. On small DataFrames, planning takes >50% of wall-clock time!
    2. Unnecessary Shuffles: Joining small dimensions without broadcast forces two shuffle
       exchanges (writing shuffle files to disk and reading them over Netty).
    3. Serialization format: Arrow-native caching stores data in column buffers that can be
       read with zero JVM-to-Python deserialization.
""")
