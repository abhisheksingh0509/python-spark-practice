"""Day 18 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

import exercises.day18_tuning_lab as ex  # noqa: E402
from exercises.day18_tuning_lab import DATE_HI, DATE_LO, LATEST_SNAPSHOT  # noqa: E402
from src.spark_utils import load  # noqa: E402


def fast_pipeline(spark):
    # 1. Pin the snapshot BEFORE the join and project the dimension to two columns.
    #    This kills the 3x fan-out AND makes the dimension trivially broadcastable.
    dim = (load(spark, "customers")
           .filter(F.col("snapshot_date") == LATEST_SNAPSHOT)
           .select("customer_id", "city"))

    # 2. Filter the fact first (order_date is the partition column -> partition pruning) and
    #    read only the four columns this question needs.
    facts = (load(spark, "orders")
             .filter(F.col("order_date").between(DATE_LO, DATE_HI))
             .filter(F.col("status") == "COMPLETED")
             .select("customer_id", F.coalesce("amount", F.lit(0.0)).alias("net")))

    # 3. Built-ins instead of the UDF: Catalyst can see through coalesce and the equality,
    #    so both push into the scan and the whole stage stays in generated JVM code.
    return facts.join(dim, "customer_id").groupBy("city").agg(F.sum("net").alias("revenue"))


ex.fast_pipeline = fast_pipeline

if __name__ == "__main__":
    ex.main()
    print("""
What actually changed, in the order that matters
  1. READ LESS   - partition pruning on order_date, and 4 columns instead of the whole row.
                   The whole-row UDF was what defeated column pruning; removing it is what
                   let the projection reach the scan.
  2. SHUFFLE LESS- the dimension is pinned and projected before the join, so it broadcasts
                   instead of sort-merging, and the fact table is filtered before it moves.
  3. FAN OUT LESS- joining all three snapshots tripled every fact row through the join, then
                   threw two thirds away. Correct, and three times the work.
  4. COMPUTE CHEAPER - when/coalesce are Catalyst expressions compiled into the generated
                   stage; the UDF was a per-row JVM->Python round trip and a codegen barrier.
  Only after all four would "get a bigger cluster" be a legitimate next step.

The general lesson: Catalyst reordered the late `.filter(order_date...)` for you without being
asked. It could do nothing at all about the UDF, the whole-row struct, or the fan-out. Optimise
the things the optimiser cannot.
""")
