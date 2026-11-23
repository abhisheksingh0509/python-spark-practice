"""Day 36 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import exercises.day36_declarative_pipelines as ex  # noqa: E402
from exercises.day36_declarative_pipelines import DeclarativePipelineContext  # noqa: E402
from src.spark_utils import load  # noqa: E402


def define_sdp_medallion_graph(ctx: DeclarativePipelineContext) -> None:
    orders = load(ctx.spark, "orders").limit(1000)
    bronze = orders.withColumn("_ingest_ts", F.current_timestamp())
    ctx.streaming_table("bronze", bronze)

    # Attach declarative expectation contract
    ctx.expect_or_drop("silver", "valid_amount", "amount >= 0")
    ctx.expect_or_drop("silver", "valid_status", "status IS NOT NULL")

    def silver_view(c: DeclarativePipelineContext) -> DataFrame:
        b = c.tables["bronze"]
        return b.dropDuplicates(["order_id"])

    ctx.materialized_view("silver", silver_view)

    def gold_view(c: DeclarativePipelineContext) -> DataFrame:
        s = c.tables["silver"]
        return s.groupBy("status").agg(
            F.count("order_id").alias("n_orders"),
            F.round(F.sum("amount"), 2).alias("revenue"),
        )

    ctx.materialized_view("gold", gold_view)


def execute_sdp_pipeline(ctx: DeclarativePipelineContext) -> dict[str, int]:
    # 1. Update bronze
    b_df = ctx.tables["bronze"]
    b_count = b_df.count()

    # 2. Update silver with expectation filtering
    s_df = ctx.tables["silver"]
    for rule_name, pred, action in ctx.expectations.get("silver", []):
        if action == "drop":
            s_df = s_df.filter(pred)
    ctx.tables["silver"] = s_df
    s_count = s_df.count()

    # 3. Update gold
    g_df = ctx.tables["gold"]
    g_count = g_df.count()

    return {
        "bronze": b_count,
        "silver": s_count,
        "gold": g_count,
    }


ex.define_sdp_medallion_graph = define_sdp_medallion_graph
ex.execute_sdp_pipeline = execute_sdp_pipeline

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark 4.3 Declarative Pipelines (SDP) replaces imperative workflow glue:
    ```python
    @materialized_view
    @expect_or_drop("valid_amount", "amount >= 0")
    def silver_orders():
        return spark.readStream.table("bronze_orders").dropDuplicates(["order_id"])
    ```
  * Spark automatically parses table dependencies, discovers the topological DAG order,
    and manages incremental checkpoint state across updates.
""")
