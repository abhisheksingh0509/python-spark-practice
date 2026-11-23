"""Day 44 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb  # noqa: E402
import pandas as pd  # noqa: E402
import polars as pl  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402
from pyspark.sql.functions import pandas_udf  # noqa: E402
from pyspark.sql.types import DoubleType  # noqa: E402

import exercises.day44_capstone as ex  # noqa: E402
from src.spark_utils import path  # noqa: E402


def step1_ingest_tickets_bronze(spark: SparkSession) -> DataFrame:
    tickets_path = path("raw", "tickets.json")
    raw = spark.read.text(tickets_path)
    return (
        raw.select(
            F.get_json_object("value", "$.ticket_id").cast("int").alias("ticket_id"),
            F.get_json_object("value", "$.customer_id").alias("customer_id"),
            F.get_json_object("value", "$.priority").alias("priority"),
            F.get_json_object("value", "$.description").alias("description"),
        )
        .filter(F.col("ticket_id").isNotNull())
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source", F.lit("raw/tickets.json"))
    )


@pandas_udf(DoubleType())
def _score_severity(priority_series: pd.Series) -> pd.Series:
    mapping = {"CRITICAL": 10.0, "HIGH": 5.0, "MEDIUM": 2.0, "LOW": 1.0}
    return priority_series.map(mapping).fillna(1.0)


def step2_cleanse_and_score_silver(bronze_df: DataFrame) -> DataFrame:
    valid_prio = "priority IN ('HIGH', 'MEDIUM', 'LOW', 'CRITICAL')"
    filtered = bronze_df.filter(valid_prio).dropDuplicates(["ticket_id"])
    return filtered.withColumn("severity_score", _score_severity(F.col("priority")))


def step3_scd2_customer_enrichment(silver_df: DataFrame, customers_scd2: DataFrame) -> DataFrame:
    current_cust = customers_scd2.filter("is_current = True")
    return silver_df.join(current_cust, "customer_id", "inner").select(
        "ticket_id", "customer_id", "city", "priority", "severity_score"
    )


def step4_gold_aggregation_and_zero_copy(enriched_silver: DataFrame) -> tuple[DataFrame, pl.DataFrame, float]:
    # 1. Spark Gold Aggregation
    spark_gold = (
        enriched_silver.groupBy("city")
        .agg(
            F.count("ticket_id").alias("ticket_count"),
            F.round(F.avg("severity_score"), 2).alias("avg_severity"),
        )
        .orderBy(F.col("ticket_count").desc())
    )

    # 2. Zero-Copy export to Polars via toArrow()
    arrow_tbl = spark_gold.toArrow()
    polars_gold = pl.from_arrow(arrow_tbl).with_columns(
        pl.col("ticket_count").rank(descending=True).alias("city_rank")
    )

    # 3. Direct In-Memory Query in DuckDB SQL
    con = duckdb.connect()
    con.register("arrow_gold", arrow_tbl)
    res = con.execute("SELECT SUM(ticket_count) FROM arrow_gold").fetchone()
    duck_tot = float(res[0]) if res and res[0] is not None else 0.0

    return spark_gold, polars_gold, duck_tot


ex.step1_ingest_tickets_bronze = step1_ingest_bronze
ex.step2_cleanse_and_score_silver = step2_cleanse_and_score_silver
ex.step3_scd2_customer_enrichment = step3_scd2_customer_enrichment
ex.step4_gold_aggregation_and_zero_copy = step4_gold_aggregation_and_zero_copy

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Congratulations! You have completed the 44-day curriculum.
  * Look at the pipeline architecture you just executed:
    1. Ingestion: JSON_TABLE / native JSON extraction reads semi-structured logs into Bronze.
    2. Processing: Vectorized Arrow UDFs calculate scores without crossing row-by-row Py4J sockets.
    3. Architecture: Medallion data quality expectations isolate dirty records into Silver.
    4. Dimension Enrichment: Auto CDC ensures point-in-time accuracy without duplicating facts.
    5. Modern Interop: `df.toArrow()` bridges Spark's distributed muscle with single-node
       Rust/C++ speed in Polars & DuckDB with ZERO disk writes!
  * You now have the typing muscle and the architectural depth to ace senior Spark/Data Engineering rounds!
""")
