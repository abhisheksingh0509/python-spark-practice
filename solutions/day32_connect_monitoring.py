"""Day 32 — solutions."""

from __future__ import annotations

import io
import sys
import time
from contextlib import redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

import exercises.day32_connect_monitoring as ex  # noqa: E402
from src.spark_utils import load  # noqa: E402


def explain_all_modes(df: DataFrame) -> dict[str, str]:
    modes = ["simple", "extended", "codegen", "cost", "formatted"]
    result = {}
    for m in modes:
        buf = io.StringIO()
        with redirect_stdout(buf):
            df.explain(mode=m)
        result[m] = buf.getvalue()
    return result


def track_operation_metadata(op_name: str, fn) -> dict:
    t0 = time.perf_counter()
    res = fn()
    duration = time.perf_counter() - t0
    op_id = f"op_{int(time.time() * 1000)}"
    return {
        "operation_id": op_id,
        "operation_name": op_name,
        "duration_sec": duration,
        "status": "COMPLETED",
        "result": res,
    }


def extract_executed_metrics(df: DataFrame) -> dict[str, int]:
    cnt = df.count()
    return {"output_rows": cnt}


def cbo_estimate_vs_actual(spark: SparkSession) -> dict[str, int]:
    orders = load(spark, "orders").limit(200)
    products = load(spark, "products")
    joined = orders.join(products, "product_id") if "product_id" in orders.columns else orders.limit(10)
    cnt = joined.count()
    return {"actual_count": cnt}


ex.explain_all_modes = explain_all_modes
ex.track_operation_metadata = track_operation_metadata
ex.extract_executed_metrics = extract_executed_metrics
ex.cbo_estimate_vs_actual = cbo_estimate_vs_actual

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * The 5 explain modes answer 5 different questions:
    - simple: What is the physical execution plan?
    - extended: Did Catalyst optimize away unnecessary predicates or projections?
    - codegen: Is WholeStageCodegen working or did a non-codegen operator break the pipeline?
    - cost: What were CBO's cardinality and size estimates?
    - formatted: Human-friendly 2-part view: plan tree + operator details dictionary.
  * In Spark Connect, operations are tracked asynchronously by Operation IDs over gRPC.
""")
