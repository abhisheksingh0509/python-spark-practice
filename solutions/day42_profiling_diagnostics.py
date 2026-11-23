"""Day 42 — solutions."""

from __future__ import annotations

import io
import sys
from contextlib import redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import exercises.day42_profiling_diagnostics as ex  # noqa: E402


def compute_column_profile(df: DataFrame, cols: list[str]) -> dict[str, dict[str, float]]:
    aggs = []
    for c in cols:
        aggs.append(F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"{c}__nulls"))
        aggs.append(F.countDistinct(F.col(c)).alias(f"{c}__distinct"))

    res = df.agg(*aggs).first().asDict()
    profile = {}
    for c in cols:
        profile[c] = {
            "null_count": int(res[f"{c}__nulls"] or 0),
            "distinct_count": int(res[f"{c}__distinct"] or 0),
        }
    return profile


def inspect_cbo_cost_plan(df: DataFrame) -> str:
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode="cost")
    return buf.getvalue()


def diagnose_join_strategy_selection(spark: SparkSession) -> dict[str, str]:
    return {
        "threshold_conf": "spark.sql.autoBroadcastJoinThreshold",
        "small_side_strategy": "BroadcastHashJoin",
        "large_side_strategy": "SortMergeJoin or ShuffledHashJoin",
    }


ex.compute_column_profile = compute_column_profile
ex.inspect_cbo_cost_plan = inspect_cbo_cost_plan
ex.diagnose_join_strategy_selection = diagnose_join_strategy_selection

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * CBO relies on `ANALYZE TABLE ... COMPUTE STATISTICS FOR ALL COLUMNS`.
  * `EXPLAIN COST` prints estimated row counts and byte sizes alongside logical operators.
  * Stale statistics lead to disastrous join decisions: e.g. broadcasting a 50GB table
    that Spark thought was only 5MB because stats were computed when the table was empty!
  * Profiling (null ratios, distinct counts) before designing pipeline schemas catches
    data drift and unexpected Cardinality explosion.
""")
