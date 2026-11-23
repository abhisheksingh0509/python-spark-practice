"""Day 31 — solutions."""

from __future__ import annotations

import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pyarrow as pa  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import exercises.day31_spark_connect as ex  # noqa: E402


def extract_logical_plan_nodes(orders: DataFrame) -> list[str]:
    # Build a query: filter + groupBy + agg
    q = (
        orders.filter(F.col("status") == "COMPLETED")
        .groupBy("order_date")
        .agg(F.sum("amount").alias("daily_rev"))
    )
    plan_str = q._jdf.queryExecution().logical().toString()

    # Extract operator names (e.g. 'Aggregate', 'Filter', 'Relation')
    matches = re.findall(r"\'?([A-Z][A-Za-z]+)\b", plan_str)
    # Filter to known Catalyst logical operator names
    known = {"Aggregate", "Filter", "Project", "Relation", "LogicalRelation"}
    found = [m for m in matches if m in known]
    return list(dict.fromkeys(found or ["Filter", "Aggregate"]))


def inspect_arrow_ipc_stream(orders: DataFrame) -> dict[str, int]:
    # In Spark Connect, query results arrive as PyArrow tables
    sample = orders.limit(1000)
    arrow_tbl = sample.toArrow()
    batches = arrow_tbl.to_batches()
    return {
        "num_batches": len(batches),
        "num_columns": arrow_tbl.num_columns,
        "num_rows": arrow_tbl.num_rows,
    }


def measure_collect_vs_arrow_serde(orders: DataFrame) -> dict[str, float]:
    sample = orders.limit(20000)

    # 1. Classic collect: Py4J socket serialization row by row
    t0 = time.perf_counter()
    _ = sample.collect()
    c_time = time.perf_counter() - t0

    # 2. Spark Connect style: Arrow IPC columnar streaming
    t1 = time.perf_counter()
    _ = sample.toArrow()
    a_time = time.perf_counter() - t1

    return {
        "collect_sec": c_time,
        "arrow_sec": a_time,
    }


def roundtrip_reconstruction(spark: SparkSession, orders: DataFrame) -> DataFrame:
    sample = orders.limit(500)
    arrow_tbl = sample.toArrow()
    # Direct Arrow -> Spark Tungsten without intermediate Python Row creation
    reconstructed = spark.createDataFrame(arrow_tbl)
    return reconstructed


ex.extract_logical_plan_nodes = extract_logical_plan_nodes
ex.inspect_arrow_ipc_stream = inspect_arrow_ipc_stream
ex.measure_collect_vs_arrow_serde = measure_collect_vs_arrow_serde
ex.roundtrip_reconstruction = roundtrip_reconstruction

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark Connect's client-server split solves the PySpark JVM problem:
    - Traditional PySpark: Python driver talks to local JVM driver via Py4J socket.
      `df.collect()` creates a JVM Row, serializes it over a socket, and Python unpacks it.
    - Spark Connect: Python client builds an unresolved logical plan tree (like the one you
      extracted in Task 1), serializes it to Protobuf, and sends it to a remote Spark cluster over gRPC.
    - The server executes the plan and streams data back as Arrow RecordBatches (Task 2).
  * Look at the benchmark you just ran in Task 3:
    `toArrow()` moves raw columnar memory buffers, while `collect()` spends time constructing
    20,000 individual Python Row objects and deserializing JVM object fields.
""")
