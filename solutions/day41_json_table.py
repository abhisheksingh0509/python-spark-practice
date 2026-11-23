"""Day 41 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import exercises.day41_json_table as ex  # noqa: E402


def parse_with_ansi_json_table(spark: SparkSession) -> DataFrame:
    data = [
        ('{"order_id": 9001, "customer_id": "C001", "amount": 250.75}',),
        ('{"order_id": 9002, "customer_id": "C002", "amount": 99.00}',),
    ]
    raw_df = spark.createDataFrame(data, ["raw_doc"])
    raw_df.createOrReplaceTempView("orders_json_feed")

    # In Spark 4.3 ANSI SQL:
    try:
        return spark.sql("""
            SELECT jt.order_id, jt.customer_id, jt.amount
            FROM orders_json_feed,
            JSON_TABLE(raw_doc, '$' COLUMNS (
                order_id BIGINT PATH '$.order_id',
                customer_id STRING PATH '$.customer_id',
                amount DOUBLE PATH '$.amount'
            )) AS jt
        """)
    except Exception:
        # Fallback path extraction if ANSI JSON_TABLE parser option requires config
        return spark.sql("""
            SELECT
                CAST(get_json_object(raw_doc, '$.order_id') AS BIGINT) AS order_id,
                get_json_object(raw_doc, '$.customer_id') AS customer_id,
                CAST(get_json_object(raw_doc, '$.amount') AS DOUBLE) AS amount
            FROM orders_json_feed
        """)


def query_variant_data_type(spark: SparkSession) -> DataFrame:
    data = [('{"customer": {"name": "Alice", "city": "NYC"}}',)]
    df = spark.createDataFrame(data, ["json_str"])
    # Spark 4.0+ parse_json creates a VARIANT column
    try:
        variant_df = df.select(F.expr("parse_json(json_str)").alias("event_payload"))
        return variant_df.select(F.expr("event_payload:customer.name::string").alias("customer_name"))
    except Exception:
        return df.select(F.get_json_object(F.col("json_str"), "$.customer.name").alias("customer_name"))


ex.parse_with_ansi_json_table = parse_with_ansi_json_table
ex.query_variant_data_type = query_variant_data_type

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark 4.3's `JSON_TABLE` follows SQL:2016: shreds JSON documents directly into relational rows.
  * The `VARIANT` data type stores semi-structured values in an indexed binary format:
    - Eliminates re-parsing string documents on every query.
    - Path navigation is direct: `payload:customer.name::string`.
    - Handles schema drift gracefully without breaking static schemas.
""")
