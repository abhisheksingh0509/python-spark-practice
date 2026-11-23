"""Day 33 — Project Feather: Small-Data Acceleration & Catalyst Planning Overhead.

Run:  python exercises/day33_project_feather.py

Project Feather addresses the "Spark latency tax" on small datasets (<100MB):
  * Catalyst planning overhead on deep transformation chains
  * Single-partition execution: bypassing distributed shuffle stages for small data
  * In-memory Arrow Cache vs Tungsten UnsafeRow deserialization
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import count_operator, get_spark, load  # noqa: E402


def measure_catalyst_planning_tax(spark: SparkSession, chain_length: int = 15) -> dict[str, float]:
    """Task 1. Measure the Catalyst planning latency vs execution latency on a small dataset.

    Take `products` (2,000 rows). Chain `chain_length` filters sequentially:
      df.filter("price > 10").filter("price > 15")...
    TODO:
      - Measure wall-clock time to analyze and optimize the plan: `df._jdf.queryExecution().optimizedPlan()`
      - Measure wall-clock time to execute `df.count()`
    Return dict: {'planning_ms': float, 'execution_ms': float, 'planning_ratio': float (planning / execution)}
    Notice that on small data, Catalyst planning often takes MORE time than the actual query!
    """
    raise NotImplementedError


def eliminate_unnecessary_shuffles(spark: SparkSession) -> tuple[DataFrame, int]:
    """Task 2. Single-partition plan optimization.

    Suppose you are joining `products` (2,000 rows) with a tiny lookup table of 5 tax categories.
    A naive `join` on non-broadcastable threshold triggers 2 `Exchange` (shuffle) operators.
    TODO:
      - Coalesce both small tables to 1 partition or force broadcast so that
        the physical plan has ZERO `Exchange` operators.
      - Return (joined_df, exchange_count).
    """
    raise NotImplementedError


def benchmark_arrow_cache_vs_uncached(orders: DataFrame) -> dict[str, float]:
    """Task 3. In-memory caching performance on small-medium datasets.

    Take `orders.limit(10000)`. Run an aggregation query:
      df.groupBy("order_date").agg(F.sum("amount"), F.count("order_id"))
    TODO:
      - Run query 3 times uncached and average execution time in ms.
      - Cache the DataFrame (`df.cache()`), trigger evaluation with `df.count()`.
      - Run the same query 3 times cached and average execution time in ms.
    Return dict: {'uncached_ms': float, 'cached_ms': float, 'speedup': float}
    """
    raise NotImplementedError


def main() -> None:
    header("Day 33 — Project Feather: Small-Data Acceleration")
    spark = get_spark("day33", shuffle_partitions=4)
    orders = load(spark, "orders")

    def t1():
        timings = measure_catalyst_planning_tax(spark, 15)
        assert_equal(timings["planning_ms"] > 0, True)
        assert_equal(timings["execution_ms"] > 0, True)
        print(f"       15-step chain: Planning={timings['planning_ms']:.1f}ms | Execution={timings['execution_ms']:.1f}ms")
        print(f"       Planning accounts for {timings['planning_ratio']*100:.1f}% of total query time!")

    def t2():
        df, exchanges = eliminate_unnecessary_shuffles(spark)
        assert_equal(exchanges, 0, "Optimized plan must have 0 Exchange operators")
        assert_equal(df.count() > 0, True)
        print("       Bypassed distributed shuffle: 0 Exchange operators in physical plan.")

    def t3():
        cache_res = benchmark_arrow_cache_vs_uncached(orders)
        assert_equal(cache_res["speedup"] >= 1.0, True)
        print(f"       Uncached: {cache_res['uncached_ms']:.1f}ms -> Cached: {cache_res['cached_ms']:.1f}ms ({cache_res['speedup']:.1f}x speedup)")

    for name, fn in [
        ("1. measure catalyst planning tax on small data", t1),
        ("2. eliminate unnecessary shuffle exchanges", t2),
        ("3. in-memory cache benchmark on repeated queries", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
