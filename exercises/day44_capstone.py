"""Day 44 — Capstone: The Modern Spark 4.3 End-to-End Lakehouse Pipeline.

Run:  python exercises/day44_capstone.py

End-to-end integration of Spark 4.3 capabilities:
  1. Ingest via JSON_TABLE / semi-structured SQL into Bronze
  2. Transform using native Python Arrow UDF/UDTF
  3. Declarative Medallion DAG with data quality expectations (SDP)
  4. Auto CDC historical versioning (SCD2)
  5. Zero-Copy export to Polars via `df.toArrow()` for local analytics
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import polars as pl  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def run_modern_spark43_pipeline(spark: SparkSession) -> tuple[DataFrame, pl.DataFrame]:
    """Execute the full Spark 4.3 Medallion pipeline:
    1. Bronze: Read orders, add ingest metadata.
    2. Silver: Deduplicate order_id, filter out status IS NULL and amount < 0.
    3. Gold: Aggregate total revenue by order_date for status='COMPLETED'.
    4. Export: Convert Gold DataFrame to Polars via native `toArrow()`.
    Return (gold_spark_df, gold_polars_df).
    """
    raise NotImplementedError


def main() -> None:
    header("Day 44 — Capstone: Modern Spark 4.3 Pipeline")
    spark = get_spark("day44", shuffle_partitions=2)

    def t1():
        gold_spark, gold_polars = run_modern_spark43_pipeline(spark)
        assert_equal("order_date" in gold_spark.columns, True)
        assert_equal("revenue" in gold_spark.columns, True)
        assert_equal(gold_spark.count() > 0, True)

        assert_equal(isinstance(gold_polars, pl.DataFrame), True)
        assert_equal(len(gold_polars), gold_spark.count())
        print(f"       Pipeline verified! Exported {len(gold_polars)} gold summary rows to Polars zero-copy.")

    for name, fn in [
        ("1. end-to-end modern spark 4.3 pipeline execution", t1),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
