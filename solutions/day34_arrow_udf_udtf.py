"""Day 34 — solutions."""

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

import exercises.day34_arrow_udf_udtf as ex  # noqa: E402
from src.spark_utils import path  # noqa: E402


@udtf(returnType="ticket_id: int, customer_id: string, tag: string, priority: string")
class ParseTicketTagsUDTF:
    """Spark 4.3 Native Python User-Defined Table Function."""

    def eval(self, raw_line: str):
        if not raw_line or not raw_line.strip():
            return
        try:
            doc = json.loads(raw_line)
            t_id = int(doc.get("ticket_id") or 0)
            c_id = str(doc.get("customer_id") or "")
            prio = str(doc.get("priority") or "NORMAL")
            tags = doc.get("tags") or ["untagged"]
            for tag in tags:
                yield t_id, c_id, str(tag).strip(), prio
        except Exception:
            return


def register_tickets_parser_udtf(spark: SparkSession) -> None:
    spark.udtf.register("parse_ticket_tags", ParseTicketTagsUDTF)


def shred_tickets_with_udtf(spark: SparkSession) -> DataFrame:
    tickets_path = path("raw", "tickets.json")
    raw = spark.read.text(tickets_path)
    raw.createOrReplaceTempView("tickets_text")
    return spark.sql("""
        SELECT t.ticket_id, t.customer_id, t.tag, t.priority
        FROM tickets_text,
        LATERAL parse_ticket_tags(value) t
    """)


# 1. Row-at-a-time UDF
_py_bucket = udf(
    lambda a: "small" if (a or 0.0) < 100 else ("medium" if (a or 0.0) < 500 else "large"),
    StringType(),
)

# 2. Vectorized Arrow / Pandas UDF
@pandas_udf(StringType())
def _arrow_bucket(s: pd.Series) -> pd.Series:
    filled = s.fillna(0.0)
    return pd.cut(
        filled,
        bins=[-float("inf"), 100.0, 500.0, float("inf")],
        labels=["small", "medium", "large"],
        right=False,
    ).astype(str)


def benchmark_udf_performance_ladder(orders: DataFrame) -> dict[str, float]:
    sample = orders.limit(50000)

    # 1. Row-at-a-time Python UDF
    t0 = time.perf_counter()
    _ = sample.select(_py_bucket("amount")).collect()
    row_sec = time.perf_counter() - t0

    # 2. Vectorized Arrow UDF
    t1 = time.perf_counter()
    _ = sample.select(_arrow_bucket("amount")).collect()
    arrow_sec = time.perf_counter() - t1

    # 3. Native Spark Built-in (WholeStageCodegen in JVM)
    amt = F.coalesce(F.col("amount"), F.lit(0.0))
    builtin_expr = F.when(amt < 100, "small").when(amt < 500, "medium").otherwise("large")
    t2 = time.perf_counter()
    _ = sample.select(builtin_expr).collect()
    builtin_sec = time.perf_counter() - t2

    return {
        "row_udf_sec": row_sec,
        "arrow_udf_sec": arrow_sec,
        "builtin_sec": builtin_sec,
    }


ex.register_tickets_parser_udtf = register_tickets_parser_udtf
ex.shred_tickets_with_udtf = shred_tickets_with_udtf
ex.benchmark_udf_performance_ladder = benchmark_udf_performance_ladder

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * UDTFs (User-Defined Table Functions) solve the 1-to-N unnesting problem natively in Python.
    In older Spark, you had to return an Array and run explode(). With `@udtf`, the generator
    yields rows directly into the downstream Catalyst execution stream.
  * Look at the UDF performance ladder you just ran:
    - Native built-in is fastest: zero Python boundary crossing, compiled into JVM bytecode.
    - Vectorized Arrow UDF is in the middle: crosses the boundary once per Arrow batch.
    - Row-at-a-time Python UDF is slowest: Py4J socket serialization penalty for every single row.
""")
