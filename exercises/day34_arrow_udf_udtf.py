"""Day 34 — Spark 4.3 Arrow UDF, Vectorized Python UDTF & The Performance Ladder.

Run:  python exercises/day34_arrow_udf_udtf.py

PySpark 4.3 vectorized execution:
  * Native Python User-Defined Table Functions (UDTF) returning multi-row records
  * Shredding raw tickets from `data/raw/tickets.json` using a custom UDTF
  * The 3-way UDF Performance Ladder: Row-by-row `@udf` vs Vectorized Arrow UDF vs Native Built-in
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402
from pyspark.sql.functions import pandas_udf, udf, udtf  # noqa: E402
from pyspark.sql.types import StringType  # noqa: E402

from src.asserts import assert_close, assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load, path  # noqa: E402


def register_tickets_parser_udtf(spark: SparkSession) -> None:
    """Task 1. Define and register a native Spark UDTF to parse messy JSON lines.

    The file `data/raw/tickets.json` contains raw JSON lines:
      {"ticket_id": 101, "customer_id": "C001", "tags": ["login", "auth"], "priority": "HIGH"}
    TODO: Define a class decorated with:
      `@udtf(returnType="ticket_id: int, customer_id: string, tag: string, priority: string")`
    In `eval(raw_json_str)`:
      - parse JSON with `json.loads`
      - yield one row for each tag in `tags`
    Register it with `spark.udtf.register("parse_ticket_tags", ...)`.
    """
    raise NotImplementedError


def shred_tickets_with_udtf(spark: SparkSession) -> DataFrame:
    """Task 2. Execute the UDTF against `data/raw/tickets.json`.

    TODO: Read `data/raw/tickets.json` as text, invoke the registered UDTF:
      `SELECT t.* FROM tickets_text, LATERAL parse_ticket_tags(value) t`
    Return DataFrame with columns: [ticket_id, customer_id, tag, priority].
    """
    raise NotImplementedError


def benchmark_udf_performance_ladder(orders: DataFrame) -> dict[str, float]:
    """Task 3. The 3-way UDF Performance Ladder on 50,000 order amounts:
      1. Row-at-a-time Python `@udf` (individual Py4J serde round-trips)
      2. Vectorized Arrow/Pandas `@pandas_udf` (operates on chunked Arrow memory)
      3. Native Spark Column expressions (`F.when().otherwise()`) — compiled into JVM bytecode

    Bucket amounts into 'small' (<100), 'medium' (<500), 'large'.
    TODO: Measure execution time for all 3 on `orders.limit(50000)` and return dict:
      {'row_udf_sec': float, 'arrow_udf_sec': float, 'builtin_sec': float}
    """
    raise NotImplementedError


def main() -> None:
    header("Day 34 — Arrow UDF, Python UDTF & Performance Ladder")
    spark = get_spark("day34", shuffle_partitions=4)
    orders = load(spark, "orders")

    def t1_t2():
        register_tickets_parser_udtf(spark)
        shredded = shred_tickets_with_udtf(spark)
        assert_equal(shredded.columns, ["ticket_id", "customer_id", "tag", "priority"])
        assert_equal(shredded.count() > 0, True)
        # Verify tag explosion
        sample = shredded.filter("ticket_id = 1").collect()
        assert_equal(len(sample) >= 1, True)
        print(f"       Shredded {shredded.count()} tag rows from raw tickets with native UDTF!")

    def t3():
        ladder = benchmark_udf_performance_ladder(orders)
        assert_equal(ladder["builtin_sec"] < ladder["row_udf_sec"], True, "Built-in must be faster than row-by-row Python UDF")
        print(f"       Row-by-Row Python UDF: {ladder['row_udf_sec']*1000:.1f}ms")
        print(f"       Arrow Vectorized UDF:  {ladder['arrow_udf_sec']*1000:.1f}ms")
        print(f"       Native Built-in:       {ladder['builtin_sec']*1000:.1f}ms")

    for name, fn in [
        ("1 & 2. native python udtf registration and execution on tickets.json", t1_t2),
        ("3. 3-way udf performance ladder benchmark", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
