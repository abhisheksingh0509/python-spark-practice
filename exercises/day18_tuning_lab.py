"""Day 18 — End-to-end tuning lab. The capstone for week 3.

Run:  python exercises/day18_tuning_lab.py

`slow_pipeline` below is written the way tired code actually looks. It is CORRECT — it returns
the right numbers — it is just expensive. Your job is to write `fast_pipeline` that returns the
IDENTICAL result while:

    * eliminating the Python UDF (no *EvalPython node in the plan)
    * reading fewer columns off disk (a shorter ReadSchema)
    * not fanning the fact table out 3x through the dimension
    * being measurably faster

The lesson underneath: Catalyst WILL reorder your filters for you. It will NOT rescue you from
a Python UDF, a fan-out join, or handing a whole row to an opaque function.

Business question: revenue per city for COMPLETED orders between 2026-01-05 and 2026-01-08.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402
from pyspark.sql.functions import udf  # noqa: E402
from pyspark.sql.types import DoubleType  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import count_operator, executed_plan, get_spark, load  # noqa: E402

DATE_LO, DATE_HI = "2026-01-05", "2026-01-08"
LATEST_SNAPSHOT = "2026-01-03"


# A UDF that takes the WHOLE ROW. This is the worst case: opaque to Catalyst, so no predicate
# pushdown, no column pruning (every column must be materialised to build the struct), no
# whole-stage codegen, and a JVM->Python round trip per row.
@udf(DoubleType())
def _net_amount(row) -> float:
    if row["status"] != "COMPLETED":
        return 0.0
    return float(row["amount"] or 0.0)


def slow_pipeline(spark: SparkSession) -> DataFrame:
    """GIVEN. Correct, and deliberately expensive. Do not edit — read it and count the sins."""
    orders = load(spark, "orders")
    customers = load(spark, "customers")

    joined = orders.join(customers, "customer_id")                      # sin 1: 3x fan-out
    joined = joined.filter(F.col("snapshot_date") == LATEST_SNAPSHOT)   # ...corrected afterwards
    joined = joined.withColumn("net", _net_amount(F.struct("*")))       # sin 2: whole-row UDF
    joined = joined.filter(F.col("order_date").between(DATE_LO, DATE_HI))
    return joined.groupBy("city").agg(F.sum("net").alias("revenue"))


def fast_pipeline(spark: SparkSession) -> DataFrame:
    """Task. Same result, none of the sins. Return (city, revenue).

    TODO:
      * pin the customer snapshot BEFORE the join, and project it to (customer_id, city)
      * express the status/amount logic with built-ins (when/coalesce), not a UDF
      * filter orders on status and the date window before joining
      * select only the columns you actually need
    """
    raise NotImplementedError


def main() -> None:
    header("Day 18 — Tuning lab")
    spark = get_spark("day18", shuffle_partitions=8)

    def read_schema(df: DataFrame) -> str:
        plan = executed_plan(df)
        return plan.split("ReadSchema:")[1].split("\n")[0] if "ReadSchema:" in plan else ""

    results = {}

    def t1():
        slow = slow_pipeline(spark)
        t0 = time.perf_counter()
        slow_rows = {r["city"]: round(r["revenue"], 2) for r in slow.collect()}
        results["slow_time"] = time.perf_counter() - t0
        results["slow"] = slow_rows
        results["slow_plan"] = executed_plan(slow)
        results["slow_schema"] = read_schema(slow)
        assert_equal(len(slow_rows) > 0, True, "baseline produced rows")

    def t2():
        fast = fast_pipeline(spark)
        assert_equal(fast.columns, ["city", "revenue"], "columns")
        t0 = time.perf_counter()
        fast_rows = {r["city"]: round(r["revenue"], 2) for r in fast.collect()}
        results["fast_time"] = time.perf_counter() - t0
        results["fast"] = fast_rows
        results["fast_plan"] = executed_plan(fast)
        results["fast_schema"] = read_schema(fast)
        assert_equal(fast_rows, results["slow"], "the numbers must be IDENTICAL — tuning is not refactoring")

    def t3():
        assert_equal("EvalPython" in results["slow_plan"], True, "(baseline really does use a UDF)")
        assert_equal("EvalPython" in results["fast_plan"], False,
                     "your version must contain no Python UDF boundary")

    def t4():
        slow_cols = results["slow_schema"].count(",") + 1
        fast_cols = results["fast_schema"].count(",") + 1
        assert_equal(fast_cols < slow_cols, True,
                     f"must read fewer columns: baseline {slow_cols}, yours {fast_cols}")
        print(f"       ReadSchema columns: baseline {slow_cols} -> yours {fast_cols}")

    def t5():
        s, f = results["slow_time"], results["fast_time"]
        print(f"       wall clock: baseline {s:.2f}s -> yours {f:.2f}s  ({s / max(f, 1e-6):.1f}x)")
        assert_equal(f < s, True, f"expected a speedup, got baseline {s:.2f}s vs yours {f:.2f}s")

    for name, fn in [("1. run the baseline", t1), ("2. your version, identical numbers", t2),
                     ("3. no Python UDF", t3), ("4. fewer columns read", t4),
                     ("5. measurably faster", t5)]:
        check(name, fn)

    print("""
Write the result up as a STAR story (qa/week3.md Day 18 Q8). The five numbers to quote:
wall clock, executor-core-seconds, bytes read, bytes shuffled, max/median task duration.
Runtime alone can improve just by adding hardware — core-seconds is the honest metric.""")
    print("\nRecall: qa/week3.md Day 18 — Q1, Q2, Q4, Q6")
    spark.stop()


if __name__ == "__main__":
    main()
