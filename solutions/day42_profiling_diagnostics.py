"""Day 42 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import exercises.day42_profiling_diagnostics as ex  # noqa: E402
from src.spark_utils import executed_plan, load  # noqa: E402


def build_join_query(spark: SparkSession) -> DataFrame:
    items = load(spark, "order_items")
    products = load(spark, "products")
    return items.join(products, "product_id").select("order_id", "product_id", "category", "unit_price")


def observe_join_strategy(df: DataFrame) -> str:
    plan = executed_plan(df)
    if "BroadcastHashJoin" in plan:
        return "BroadcastHashJoin"
    if "SortMergeJoin" in plan:
        return "SortMergeJoin"
    if "ShuffledHashJoin" in plan:
        return "ShuffledHashJoin"
    return "Unknown"


def demonstrate_cbo_join_strategy_flip(spark: SparkSession) -> dict[str, str]:
    # 1. Force SortMergeJoin by disabling broadcast threshold (-1)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    smj_df = build_join_query(spark)
    strat1 = observe_join_strategy(smj_df)

    # 2. Enable CBO broadcast threshold (10MB)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10MB")
    bhj_df = build_join_query(spark)
    strat2 = observe_join_strategy(bhj_df)

    return {
        "forced_sort_merge": strat1,
        "optimized_broadcast": strat2,
    }


def profile_dataframe_columns(df: DataFrame, cols: list[str]) -> DataFrame:
    total_cnt = df.count()
    aggs = []
    for c in cols:
        aggs.append(F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"{c}__nulls"))
        aggs.append(F.countDistinct(F.col(c)).alias(f"{c}__distinct"))

    metrics = df.agg(*aggs).first().asDict()

    rows = []
    for c in cols:
        null_cnt = int(metrics[f"{c}__nulls"] or 0)
        null_pct = round(100.0 * null_cnt / total_cnt, 2) if total_cnt else 0.0
        dist_cnt = int(metrics[f"{c}__distinct"] or 0)
        rows.append((c, total_cnt, null_cnt, null_pct, dist_cnt))

    spark = df.sparkSession
    schema = "column_name string, total_rows long, null_count long, null_pct double, distinct_count long"
    return spark.createDataFrame(rows, schema=schema)


ex.build_join_query = build_join_query
ex.observe_join_strategy = observe_join_strategy
ex.demonstrate_cbo_join_strategy_flip = demonstrate_cbo_join_strategy_flip
ex.profile_dataframe_columns = profile_dataframe_columns

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * BroadcastHashJoin is the golden join strategy when one side is small (<10MB):
    - Zero network shuffle on the large table.
    - Zero disk spills.
  * In Task 2, you saw how setting `autoBroadcastJoinThreshold` flips the plan from
    two expensive `Exchange` shuffle stages (SortMergeJoin) to a single broadcast distribution.
  * Column profiling before building production schemas detects dirty data early:
    - High null ratios identify broken source ingest feeds.
    - Extreme distinct counts warn against building high-cardinality partitions.
""")
