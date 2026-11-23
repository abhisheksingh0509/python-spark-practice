"""Day 31 — Spark Connect: Real Plan Compilation & Arrow Streaming IPC.

Run:  python exercises/day31_spark_connect.py

Spark Connect decouples the client from the JVM driver:
  * Client side: Builds an unresolved Logical Plan (compiled to Protobuf) with ZERO JVM calls
  * Server side: Catalyst resolves, optimizes, and executes the physical query
  * Wire format: Data streams back as Apache Arrow RecordBatches instead of Py4J rows
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pyarrow as pa  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def extract_logical_plan_nodes(df: DataFrame) -> list[str]:
    """Task 1. Deconstruct the Catalyst Logical Plan.

    TODO: When you write a DataFrame query in Spark Connect, the client transmits the
    unresolved logical plan tree.
    Build a query on `orders`: filter status == 'COMPLETED', group by order_date, sum amount.
    Extract the plan operators (e.g. 'Aggregate', 'Filter', 'Relation') from
    `df._jdf.queryExecution().logical().toString()`.
    Return a list of operator names present in the tree.
    """
    raise NotImplementedError


def inspect_arrow_ipc_stream(orders: DataFrame) -> dict[str, int]:
    """Task 2. Inspect the Arrow IPC format used by Spark Connect.

    TODO: Spark Connect streams query results back as Arrow RecordBatches.
    Convert `orders.limit(1000)` to Arrow via `orders.toArrow()`.
    Inspect the `pyarrow.Table`:
      - count of batches (`len(table.to_batches())`)
      - total number of columns (`table.num_columns`)
      - total rows (`table.num_rows`)
    Return a dict: {'num_batches': int, 'num_columns': int, 'num_rows': int}
    """
    raise NotImplementedError


def measure_collect_vs_arrow_serde(orders: DataFrame) -> dict[str, float]:
    """Task 3. Measure Py4J Row Serde vs Arrow Streaming Serde.

    TODO:
      - Measure time to run `orders.limit(20000).collect()` (classic Py4J row deserialization)
      - Measure time to run `orders.limit(20000).toArrow()` (Spark Connect streaming Arrow format)
    Return dict: {'collect_sec': float, 'arrow_sec': float}
    Notice which one is faster on 20,000 rows.
    """
    raise NotImplementedError


def roundtrip_reconstruction(spark: SparkSession, orders: DataFrame) -> DataFrame:
    """Task 4. Reconstruct a DataFrame from an Arrow table without disk I/O.

    TODO: Stream `orders.limit(500)` into an Arrow Table via `.toArrow()`,
    then recreate a Spark DataFrame via `spark.createDataFrame(arrow_table)`.
    Compute total revenue in both frames and verify they reconcile exactly.
    Return the reconstructed DataFrame.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 31 — Spark Connect Architecture & Serde Benchmarking")
    spark = get_spark("day31", shuffle_partitions=4)
    orders = load(spark, "orders")

    def t1():
        nodes = extract_logical_plan_nodes(orders)
        assert_equal(isinstance(nodes, list), True)
        assert_equal(len(nodes) >= 2, True)
        print(f"       Extracted {len(nodes)} logical plan operators: {nodes[:3]}...")

    def t2():
        info = inspect_arrow_ipc_stream(orders)
        assert_equal(info["num_rows"], 1000)
        assert_equal(info["num_columns"], len(orders.columns))
        assert_equal(info["num_batches"] >= 1, True)
        print(f"       Arrow IPC stream: {info['num_rows']} rows in {info['num_batches']} batch(es)")

    def t3():
        timings = measure_collect_vs_arrow_serde(orders)
        assert_equal(timings["collect_sec"] > 0, True)
        assert_equal(timings["arrow_sec"] > 0, True)
        print(f"       collect() [Py4J Rows]: {timings['collect_sec']*1000:.1f}ms")
        print(f"       toArrow() [Connect IPC]: {timings['arrow_sec']*1000:.1f}ms")

    def t4():
        reconstructed = roundtrip_reconstruction(spark, orders)
        assert_equal(reconstructed.count(), 500)
        assert_equal(reconstructed.columns, orders.columns)

    for name, fn in [
        ("1. catalyst logical plan decomposition", t1),
        ("2. inspect arrow ipc streaming batches", t2),
        ("3. benchmark collect() vs toArrow() serde", t3),
        ("4. zero-disk arrow roundtrip reconstruction", t4),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
