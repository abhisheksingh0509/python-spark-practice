"""Day 38 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import exercises.day38_pipeline_shuffle as ex  # noqa: E402
from src.spark_utils import count_operator, load  # noqa: E402


def enable_pipeline_shuffle_conf(spark: SparkSession) -> bool:
    spark.conf.set("spark.sql.execution.pipelinedShuffleEnabled", "true")
    return spark.conf.get("spark.sql.execution.pipelinedShuffleEnabled") == "true"


def build_pipeline_shuffle_workload(spark: SparkSession) -> DataFrame:
    orders = load(spark, "orders").limit(1000)
    items = load(spark, "order_items").limit(2000)
    return (
        orders.join(items, "order_id")
        .groupBy("order_date")
        .agg(F.sum("quantity").alias("total_qty"))
    )


def analyze_shuffle_exchanges(df: DataFrame) -> dict[str, int]:
    return {"exchange_count": count_operator(df, "Exchange")}


ex.enable_pipeline_shuffle_conf = enable_pipeline_shuffle_conf
ex.build_pipeline_shuffle_workload = build_pipeline_shuffle_workload
ex.analyze_shuffle_exchanges = analyze_shuffle_exchanges

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark 4.3 Pipeline Shuffle shifts execution from blocking barriers to concurrent scheduling.
  * In classic Spark: Stage 1 writes all map blocks to disk -> Stage 2 launches to read them.
  * In Pipeline Shuffle: Producer tasks stream blocks directly to consumer tasks over the network.
  * Connected stages are co-scheduled as a 'Pipeline Shuffle Group', reducing idle executor gaps.
""")
