"""Day 34 — Spark 4.3 Arrow-Native Python: Vectorized Arrow UDFs & Native Python UDTFs.

Run:  python exercises/day34_arrow_udf_udtf.py

Spark 4.3 Arrow execution enhancements:
  * Native Python User-Defined Table Functions (UDTF) via `@udtf` returning multiple rows & columns
  * Vectorized Arrow UDFs using `pyarrow.compute` kernels
  * Evaluating physical execution plans for ArrowEvalPython
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pyarrow.compute as pc  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402
from pyspark.sql.functions import udtf  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def create_tickets_udtf(spark: SparkSession):
    """Task 1. Implement a native Spark User-Defined Table Function (UDTF).

    TODO: In Spark 4.x, define a class with an `eval` method and decorate it with
    `@udtf(returnType="ticket_id: int, tag: string")`.
    The `eval` method takes (ticket_id: int, tags_str: str) and yields (ticket_id, tag)
    for each comma-separated tag. Register it with `spark.udtf.register("parse_tags", ...)`.
    """
    raise NotImplementedError


def run_tickets_udtf(spark: SparkSession) -> DataFrame:
    """Task 2. Execute the registered UDTF using Spark SQL:
    SELECT * FROM parse_tags(ticket_id, tags_str) on sample input:
      [(1, "billing,payment"), (2, "login,auth,security")]
    Return the flattened tabular DataFrame with columns: [ticket_id, tag].
    """
    raise NotImplementedError


def label_amount_arrow_vectorized(orders: DataFrame) -> DataFrame:
    """Task 3. Implement an Arrow-vectorized UDF operating on PyArrow arrays.

    TODO: Bucket `amount` into 'small' (<100), 'medium' (<500), 'large'
    using Arrow batch processing. Return (order_id, bucket).
    """
    raise NotImplementedError


def main() -> None:
    header("Day 34 — Spark 4.3 Native Arrow UDF & UDTF")
    spark = get_spark("day34", shuffle_partitions=4)
    orders = load(spark, "orders").limit(500)

    def t1_t2():
        create_tickets_udtf(spark)
        df = run_tickets_udtf(spark)
        assert_equal(df.columns, ["ticket_id", "tag"])
        assert_equal(df.count(), 5)
        tags = [r["tag"] for r in df.orderBy("ticket_id", "tag").collect()]
        assert_equal(tags, ["billing", "payment", "auth", "login", "security"])

    def t3():
        df = label_amount_arrow_vectorized(orders)
        assert_equal(df.columns, ["order_id", "bucket"])
        assert_equal(df.count(), 500)
        buckets = {r["bucket"] for r in df.select("bucket").distinct().collect()}
        assert_equal(buckets.issubset({"small", "medium", "large"}), True)

    for name, fn in [
        ("1 & 2. native python udtf registration and execution", t1_t2),
        ("3. arrow vectorized amount bucketing", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
