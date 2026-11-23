"""Day 35 — solutions."""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb  # noqa: E402
import polars as pl  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402

import exercises.day35_zero_copy_interop as ex  # noqa: E402


def spark_to_polars_via_arrow(spark_df: DataFrame) -> pl.DataFrame:
    arrow_tbl = spark_df.toArrow()
    return pl.from_arrow(arrow_tbl)


def polars_to_spark_via_arrow(spark: SparkSession, pl_df: pl.DataFrame) -> DataFrame:
    arrow_tbl = pl_df.to_arrow()
    return spark.createDataFrame(arrow_tbl)


def query_spark_via_duckdb(spark_df: DataFrame, sql_query: str) -> pl.DataFrame:
    arrow_tbl = spark_df.toArrow()
    con = duckdb.connect()
    con.register("arrow_tbl", arrow_tbl)
    return con.execute(sql_query).pl()


def compare_to_pandas_vs_arrow(spark_df: DataFrame) -> dict[str, float]:
    t0 = time.perf_counter()
    _ = spark_df.toPandas()
    p_time = time.perf_counter() - t0

    t1 = time.perf_counter()
    _ = spark_df.toArrow()
    a_time = time.perf_counter() - t1

    return {
        "to_pandas_sec": p_time,
        "to_arrow_sec": a_time,
    }


ex.spark_to_polars_via_arrow = spark_to_polars_via_arrow
ex.polars_to_spark_via_arrow = polars_to_spark_via_arrow
ex.query_spark_via_duckdb = query_spark_via_duckdb
ex.compare_to_pandas_vs_arrow = compare_to_pandas_vs_arrow

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark 4.0 toArrow() bypasses Pandas serialization entirely.
  * Polars and DuckDB share Apache Arrow's columnar in-memory layout:
    - pl.from_arrow(arrow_table) is essentially a pointer swap with zero copies.
    - DuckDB registers Arrow tables in-memory and executes vectorized OLAP queries directly.
  * Bottleneck consideration: toArrow() collects data to the driver node. Always aggregate
    or filter in Spark before pulling Arrow batches into single-node tools.
""")
