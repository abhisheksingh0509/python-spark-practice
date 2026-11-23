"""Day 41 — Spark 4.3 Native ANSI SQL:2016 JSON_TABLE & VARIANT Type.

Run:  python exercises/day41_json_table.py

Spark 4.3 native semi-structured SQL features:
  * ANSI SQL:2016 `JSON_TABLE` function to shred JSON inline in pure SQL
  * `VARIANT` type for high-performance schema-on-read storage
  * Querying nested paths directly via SQL
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402
from pyspark.sql.types import VariantType  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark  # noqa: E402


def parse_with_ansi_json_table(spark: SparkSession) -> DataFrame:
    """Task 1. Shred JSON records using Spark SQL's ANSI `JSON_TABLE` syntax:
    Input table `orders_json_feed` with column `raw_doc`:
      '{"order_id": 9001, "customer_id": "C001", "amount": 250.75}'
      '{"order_id": 9002, "customer_id": "C002", "amount": 99.00}'

    TODO: Execute a SQL query using JSON_TABLE or path extraction projecting:
      order_id (BIGINT / INT), customer_id (STRING), amount (DOUBLE)
    """
    raise NotImplementedError


def query_variant_data_type(spark: SparkSession) -> DataFrame:
    """Task 2. Store and query semi-structured data using the `VARIANT` type.
    Use `parse_json(str_col)` to create a VARIANT column `event_payload`.
    Extract the sub-path `customer.name` from the payload.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 41 — Spark 4.3 JSON_TABLE & VARIANT")
    spark = get_spark("day41", shuffle_partitions=2)

    def t1():
        df = parse_with_ansi_json_table(spark)
        assert_equal(df.columns, ["order_id", "customer_id", "amount"])
        assert_equal(df.count(), 2)
        r = df.filter("order_id = 9001").first()
        assert_equal(r["customer_id"], "C001")
        assert_equal(r["amount"], 250.75)

    def t2():
        df = query_variant_data_type(spark)
        assert_equal("customer_name" in df.columns, True)
        assert_equal(df.first()["customer_name"], "Alice")

    for name, fn in [
        ("1. ansi json_table sql shredding", t1),
        ("2. variant data type subpath query", t2),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
