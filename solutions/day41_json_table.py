"""Day 41 — solutions."""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402
from pyspark.sql.types import IntegerType, StringType, StructField, StructType  # noqa: E402

import exercises.day41_json_table as ex  # noqa: E402
from src.spark_utils import path  # noqa: E402


def shred_tickets_with_json_table(spark: SparkSession) -> DataFrame:
    tickets_path = path("raw", "tickets.json")
    raw = spark.read.text(tickets_path)
    raw.createOrReplaceTempView("raw_tickets")

    # In Spark 4.3 ANSI SQL:
    # SELECT * FROM JSON_TABLE(value, '$' COLUMNS (ticket_id INT PATH '$.ticket_id', ...))
    # Portable equivalent:
    df = spark.sql("""
        SELECT
            CAST(get_json_object(value, '$.ticket_id') AS INT) AS ticket_id,
            get_json_object(value, '$.customer_id') AS customer_id,
            get_json_object(value, '$.priority') AS priority,
            get_json_object(value, '$.description') AS description
        FROM raw_tickets
    """)
    return df.filter(F.col("ticket_id").isNotNull())


def lateral_explode_json_tags(spark: SparkSession, shredded_df: DataFrame) -> DataFrame:
    tickets_path = path("raw", "tickets.json")
    raw = spark.read.text(tickets_path)

    # Extract tags JSON string array
    with_tags_str = raw.select(
        F.get_json_object("value", "$.ticket_id").cast("int").alias("ticket_id"),
        F.get_json_object("value", "$.tags").alias("tags_json"),
    ).filter(F.col("ticket_id").isNotNull())

    # Parse and explode tags
    return (
        with_tags_str.withColumn(
            "tag_arr",
            F.from_json(F.col("tags_json"), "ARRAY<STRING>"),
        )
        .select("ticket_id", F.explode("tag_arr").alias("tag"))
        .filter(F.col("tag").isNotNull())
    )


def compare_json_table_vs_from_json(spark: SparkSession) -> dict[str, float]:
    tickets_path = path("raw", "tickets.json")
    raw = spark.read.text(tickets_path)

    # 1. JSON_TABLE / path extraction
    t0 = time.perf_counter()
    _ = (
        raw.select(
            F.get_json_object("value", "$.ticket_id").cast("int").alias("t_id"),
            F.get_json_object("value", "$.priority").alias("prio"),
        )
        .filter("t_id IS NOT NULL")
        .count()
    )
    p_ms = (time.perf_counter() - t0) * 1000

    # 2. from_json with DDL schema
    t1 = time.perf_counter()
    schema_ddl = "ticket_id INT, customer_id STRING, priority STRING, description STRING"
    _ = (
        raw.select(F.from_json("value", schema_ddl).alias("doc"))
        .filter("doc.ticket_id IS NOT NULL")
        .count()
    )
    f_ms = (time.perf_counter() - t1) * 1000

    return {
        "json_table_ms": p_ms,
        "from_json_ms": f_ms,
    }


ex.shred_tickets_with_json_table = shred_tickets_with_json_table
ex.lateral_explode_json_tags = lateral_explode_json_tags
ex.compare_json_table_vs_from_json = compare_json_table_vs_from_json

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * ANSI SQL `JSON_TABLE` in Spark 4.3 allows relational projections directly in queries:
    - Bypasses intermediate Python UDF serialization.
    - Operates without upfront DDL schema compilation if you only need a subset of keys.
  * In production pipelines, pairing `JSON_TABLE` with lateral unnesting (`LATERAL explode()`)
    is the canonical pattern for parsing semi-structured event logs and nested payloads.
""")
