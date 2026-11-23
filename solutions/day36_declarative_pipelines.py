"""Day 36 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

import exercises.day36_declarative_pipelines as ex  # noqa: E402
from src.spark_utils import path  # noqa: E402


def build_bronze_tickets(spark: SparkSession) -> DataFrame:
    tickets_path = path("raw", "tickets.json")
    return (
        spark.read.text(tickets_path)
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.lit("raw/tickets.json"))
    )


def parse_and_apply_expectations(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    # Extract fields from JSON
    parsed = bronze_df.select(
        F.get_json_object("value", "$.ticket_id").cast("int").alias("ticket_id"),
        F.get_json_object("value", "$.customer_id").alias("customer_id"),
        F.get_json_object("value", "$.priority").alias("priority"),
        F.get_json_object("value", "$.description").alias("description"),
        "_ingest_ts",
    )

    valid_prio = "priority IN ('HIGH', 'MEDIUM', 'LOW', 'CRITICAL')"
    valid_id = "ticket_id IS NOT NULL"

    # Evaluate rules
    with_flags = parsed.withColumn(
        "violation_reason",
        F.when(F.col("ticket_id").isNull(), "NULL_TICKET_ID")
        .when(~F.expr(valid_prio), "INVALID_PRIORITY")
        .otherwise(F.lit(None)),
    )

    silver_valid = with_flags.filter(F.col("violation_reason").isNull()).drop("violation_reason")
    quarantine = with_flags.filter(F.col("violation_reason").isNotNull())

    return silver_valid, quarantine


def build_gold_ticket_metrics(silver_df: DataFrame) -> DataFrame:
    return (
        silver_df.groupBy("priority")
        .agg(
            F.count("ticket_id").alias("ticket_count"),
            F.countDistinct("customer_id").alias("unique_customers"),
        )
        .orderBy(F.col("ticket_count").desc())
    )


ex.build_bronze_tickets = build_bronze_tickets
ex.parse_and_apply_expectations = parse_and_apply_expectations
ex.build_gold_ticket_metrics = build_gold_ticket_metrics

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * In Spark Declarative Pipelines (SDP), expectations (@expect / expect_or_drop) are part
    of the declared dataset definition rather than manual procedural filter calls.
  * Bad records are partitioned into a quarantine dataset with violation reasons, preventing
    dirty inputs from silently poisoning downstream Gold aggregates.
  * Downstream Gold views automatically depend on clean Silver outputs via declared lineage.
""")
