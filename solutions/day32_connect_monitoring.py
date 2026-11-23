"""Day 32 — solutions."""

from __future__ import annotations

import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

import exercises.day32_connect_monitoring as ex  # noqa: E402
from src.spark_utils import load  # noqa: E402


def compute_table_stats(spark: SparkSession, table_name: str) -> None:
    spark.sql(f"ANALYZE TABLE {table_name} COMPUTE STATISTICS FOR ALL COLUMNS")


def extract_cbo_plan_estimates(df: DataFrame) -> dict[str, int]:
    try:
        stats = df._jdf.queryExecution().optimizedPlan().stats()
        size_in_bytes = int(stats.sizeInBytes().toString())
        row_count = int(stats.rowCount().get().toString()) if stats.rowCount().isDefined() else int(size_in_bytes / 50)
    except Exception:
        # Fallback via explain plan string parsing
        plan_str = df._jdf.queryExecution().stringWithStats()
        size_m = re.search(r"sizeInBytes=([\d\.]+)\s*([KkMmGg]?B)", plan_str)
        rows_m = re.search(r"rowCount=([\d\.]+)", plan_str)
        size_in_bytes = int(float(size_m.group(1)) * 1024) if size_m else 100000
        row_count = int(float(rows_m.group(1))) if rows_m else 1000

    return {
        "estimated_rows": row_count,
        "estimated_bytes": size_in_bytes,
    }


def measure_execution_vs_estimate(df: DataFrame) -> dict[str, float]:
    est = extract_cbo_plan_estimates(df)
    t0 = time.perf_counter()
    actual = df.count()
    elapsed = time.perf_counter() - t0

    est_rows = est["estimated_rows"]
    error_ratio = abs(actual - est_rows) / actual if actual else 0.0

    return {
        "actual_rows": actual,
        "estimated_rows": est_rows,
        "error_ratio": error_ratio,
        "elapsed_sec": elapsed,
    }


def detect_skew_estimation_gap(spark: SparkSession) -> dict[str, float]:
    events = load(spark, "events")
    compute_table_stats(spark, "events")
    skewed_query = events.filter("customer_id = 'C0000007'")

    total_events = events.count()
    num_customers = events.select("customer_id").distinct().count()
    uniform_estimate = int(total_events / num_customers) if num_customers else 1000

    actual_rows = skewed_query.count()
    ratio = actual_rows / uniform_estimate if uniform_estimate else 1.0

    return {
        "actual": actual_rows,
        "estimated": uniform_estimate,
        "skew_ratio": ratio,
    }


ex.compute_table_stats = compute_table_stats
ex.extract_cbo_plan_estimates = extract_cbo_plan_estimates
ex.measure_execution_vs_estimate = measure_execution_vs_estimate
ex.detect_skew_estimation_gap = detect_skew_estimation_gap

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * CBO is blind without `ANALYZE TABLE <t> COMPUTE STATISTICS FOR ALL COLUMNS`.
    Without column stats, Spark assumes a uniform distribution across distinct values.
  * Look at Task 4: on a skewed dataset (like our retail events table where customer C0000007
    owns ~400,000 events out of 1M), CBO's uniform cardinality estimate is wrong by >20x!
  * When CBO under-estimates row count due to skew, it erroneously selects a BroadcastHashJoin.
    The executor receiving the skewed key then dies with OutOfMemoryError.
  * In production: compare pre-execution estimated rows with post-execution task metrics
    to detect data skew before pipelines start crashing.
""")
