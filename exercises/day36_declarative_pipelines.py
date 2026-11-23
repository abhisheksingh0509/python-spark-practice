"""Day 36 — Spark 4.3 Declarative Pipelines (SDP) Specification & Execution.

Run:  python exercises/day36_declarative_pipelines.py

Spark Declarative Pipelines (SDP) in Spark 4.3:
  * Defining declared datasets with dependency resolution
  * Distinguishing `@streaming_table` (append) from `@materialized_view` (stateful recompute)
  * Declarative quality contracts: `@expect`, `@expect_or_drop`, `@expect_or_fail`
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


class DeclarativePipelineContext:
    """Spark 4.3 Declarative Pipeline Definition Context."""

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.tables: dict[str, DataFrame] = {}
        self.expectations: dict[str, list[tuple[str, str, str]]] = {}

    def streaming_table(self, name: str, source_df: DataFrame):
        """Declare an append-only ingestion stream."""
        self.tables[name] = source_df

    def materialized_view(self, name: str, query_fn):
        """Declare a materialized view derived from upstream tables."""
        self.tables[name] = query_fn(self)

    def expect_or_drop(self, table_name: str, rule_name: str, predicate: str):
        """Enforce data quality expectation; rows violating predicate are dropped."""
        self.expectations.setdefault(table_name, []).append((rule_name, predicate, "drop"))


def define_sdp_medallion_graph(ctx: DeclarativePipelineContext) -> None:
    """Task 1. Define Bronze, Silver, and Gold in the Declarative Pipeline context:
      - bronze: ingest raw orders with `_ingest_ts`
      - silver: materialized view filtering out null status, amount >= 0, deduplicated on order_id
      - gold: aggregate revenue by status
    """
    raise NotImplementedError


def execute_sdp_pipeline(ctx: DeclarativePipelineContext) -> dict[str, int]:
    """Task 2. Trigger pipeline resolution and update.
    Apply quality expectations, compute tables, and return row counts for each table:
      {'bronze': count, 'silver': count, 'gold': count}
    """
    raise NotImplementedError


def main() -> None:
    header("Day 36 — Spark 4.3 Declarative Pipelines (SDP)")
    spark = get_spark("day36", shuffle_partitions=4)
    ctx = DeclarativePipelineContext(spark)

    def t1_t2():
        define_sdp_medallion_graph(ctx)
        counts = execute_sdp_pipeline(ctx)
        assert_equal(counts["bronze"] > 0, True)
        assert_equal(counts["silver"] > 0, True)
        assert_equal(counts["gold"] > 0, True)
        assert_equal(counts["silver"] <= counts["bronze"], True, "silver filters should drop invalid/duplicate rows")
        print(f"       Pipeline executed: Bronze={counts['bronze']}, Silver={counts['silver']}, Gold={counts['gold']}")

    for name, fn in [
        ("1 & 2. declarative sdp medallion pipeline execution", t1_t2),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
