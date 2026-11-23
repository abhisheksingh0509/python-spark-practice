"""Day 35 — Zero-Copy Interop: Spark 4.0 ↔ Polars ↔ DuckDB via Apache Arrow.

Run:  python exercises/day35_zero_copy_interop.py

Apache Arrow serves as the universal columnar in-memory format:
  * Spark 4.0 DataFrame.toArrow() -> PyArrow Table
  * PyArrow Table -> Polars DataFrame (zero-copy buffer sharing)
  * Polars / PyArrow -> DuckDB SQL
  * DuckDB / Polars -> Spark 4.0 createDataFrame()
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb  # noqa: E402
import polars as pl  # noqa: E402
import pyarrow as pa  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def spark_to_polars_via_arrow(spark_df: DataFrame) -> pl.DataFrame:
    """Task 1. Convert a Spark 4.0 DataFrame directly to Polars via `toArrow()`.

    TODO: Use `spark_df.toArrow()` to get a PyArrow Table,
    then use `pl.from_arrow(arrow_table)` to construct a Polars DataFrame.
    """
    raise NotImplementedError


def polars_to_spark_via_arrow(spark: SparkSession, pl_df: pl.DataFrame) -> DataFrame:
    """Task 2. Convert a Polars DataFrame back to a Spark 4.0 DataFrame.

    TODO: Convert Polars to Arrow with `pl_df.to_arrow()`,
    then build a Spark DataFrame with `spark.createDataFrame(arrow_tbl)`.
    """
    raise NotImplementedError


def query_spark_via_duckdb(spark_df: DataFrame, sql_query: str) -> pl.DataFrame:
    """Task 3. Query a Spark DataFrame using DuckDB via Arrow without writing to disk.

    TODO: Export `spark_df` to Arrow (`toArrow()`), query it in DuckDB:
      `con = duckdb.connect()`
      `con.register("arrow_tbl", arrow_tbl)`
      `res = con.execute(sql_query).pl()`
    Return the result as a Polars DataFrame.
    """
    raise NotImplementedError


def compare_to_pandas_vs_arrow(spark_df: DataFrame) -> dict[str, float]:
    """Task 4. Benchmark toPandas() vs toArrow() on a Spark DataFrame.

    TODO: Measure the time taken to run `spark_df.toPandas()` vs `spark_df.toArrow()`.
    Return dict: {'to_pandas_sec': float, 'to_arrow_sec': float}
    """
    raise NotImplementedError


def main() -> None:
    header("Day 35 — Zero-Copy Interop: Spark ↔ Polars ↔ DuckDB")
    spark = get_spark("day35", shuffle_partitions=4)
    orders = load(spark, "orders").limit(1000)

    def t1():
        p_df = spark_to_polars_via_arrow(orders)
        assert_equal(isinstance(p_df, pl.DataFrame), True)
        assert_equal(len(p_df), 1000)
        assert_equal(set(p_df.columns), set(orders.columns))

    def t2():
        sample_pl = pl.DataFrame({"id": [1, 2, 3], "val": ["a", "b", "c"]})
        sp_df = polars_to_spark_via_arrow(spark, sample_pl)
        assert_equal(sp_df.count(), 3)
        assert_equal(sp_df.columns, ["id", "val"])

    def t3():
        q = "SELECT status, COUNT(*) as cnt FROM arrow_tbl GROUP BY status ORDER BY cnt DESC"
        res = query_spark_via_duckdb(orders, q)
        assert_equal(isinstance(res, pl.DataFrame), True)
        assert_equal("cnt" in res.columns, True)

    def t4():
        b = compare_to_pandas_vs_arrow(orders)
        assert_equal(b["to_arrow_sec"] >= 0.0, True)
        assert_equal(b["to_pandas_sec"] >= 0.0, True)
        print(f"       toArrow: {b['to_arrow_sec']*1000:.1f}ms, toPandas: {b['to_pandas_sec']*1000:.1f}ms")

    for name, fn in [
        ("1. spark to polars via toArrow()", t1),
        ("2. polars to spark via createDataFrame(arrow)", t2),
        ("3. query spark data in duckdb via arrow", t3),
        ("4. benchmark toPandas vs toArrow", t4),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
