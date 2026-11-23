"""Day 34 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402
from pyspark.sql.functions import pandas_udf, udtf  # noqa: E402
from pyspark.sql.types import StringType  # noqa: E402

import exercises.day34_arrow_udf_udtf as ex  # noqa: E402


@udtf(returnType="ticket_id: int, tag: string")
class ParseTagsUDTF:
    """Spark 4.3 Native Python User-Defined Table Function (UDTF)."""

    def eval(self, ticket_id: int, tags_str: str):
        if tags_str:
            for tag in tags_str.split(","):
                yield ticket_id, tag.strip()


def create_tickets_udtf(spark: SparkSession):
    spark.udtf.register("parse_tags", ParseTagsUDTF)


def run_tickets_udtf(spark: SparkSession) -> DataFrame:
    sample_data = [(1, "billing,payment"), (2, "login,auth,security")]
    df = spark.createDataFrame(sample_data, ["ticket_id", "tags_str"])
    df.createOrReplaceTempView("tickets_raw")
    return spark.sql("SELECT t.ticket_id, t.tag FROM tickets_raw, LATERAL parse_tags(ticket_id, tags_str) t")


@pandas_udf(StringType())
def _arrow_bucket_series(s: pd.Series) -> pd.Series:
    filled = s.fillna(0.0)
    return pd.cut(
        filled,
        bins=[-float("inf"), 100.0, 500.0, float("inf")],
        labels=["small", "medium", "large"],
        right=False,
    ).astype(str)


def label_amount_arrow_vectorized(orders: DataFrame) -> DataFrame:
    return orders.select("order_id", _arrow_bucket_series(F.col("amount")).alias("bucket"))


ex.create_tickets_udtf = create_tickets_udtf
ex.run_tickets_udtf = run_tickets_udtf
ex.label_amount_arrow_vectorized = label_amount_arrow_vectorized

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark 4.3 User-Defined Table Functions (UDTF) inherit from the `@udtf` decorator.
  * The `eval()` method yields rows directly into Catalyst's query execution stream.
  * You invoke UDTFs in SQL directly via `LATERAL my_udtf(...)` or `TABLE(my_udtf(...))`.
  * Arrow-vectorized UDFs operate on columnar chunks, eliminating row-by-row Py4J overhead.
""")
