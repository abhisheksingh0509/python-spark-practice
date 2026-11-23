"""Day 36 — Spark 4.3 Declarative Pipelines (SDP) on Semi-Structured Raw Tickets.

Run:  python exercises/day36_declarative_pipelines.py

Spark Declarative Pipelines (SDP) architecture on messy real-world data:
  * Bronze: Raw ingest of `data/raw/tickets.json` with metadata columns
  * Silver: Declared materialized view enforcing data quality expectations:
    - `@expect("valid_ticket_id", "ticket_id IS NOT NULL")`
    - `@expect_or_drop("valid_priority", "priority IN ('HIGH', 'MEDIUM', 'LOW', 'CRITICAL')")`
  * Quarantine: Isolate failing records with violation reasons
  * Gold: Business aggregation materialized view computing ticket resolution metrics
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, path  # noqa: E402


def build_bronze_tickets(spark: SparkSession) -> DataFrame:
    """Task 1. Ingest `data/raw/tickets.json` into a Bronze streaming table.

    TODO:
      - Read `data/raw/tickets.json` as text.
      - Attach metadata:
        `_ingest_ts` (current timestamp)
        `_source_file` (literal 'raw/tickets.json')
    Return DataFrame with columns: [value, _ingest_ts, _source_file].
    """
    raise NotImplementedError


def parse_and_apply_expectations(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Task 2. Build Silver Materialized View with Data Quality Expectations.

    TODO:
      - Extract from JSON `value`:
        ticket_id (INT)
        customer_id (STRING)
        priority (STRING)
        description (STRING)
      - Evaluate expectations:
        Rule 1: ticket_id IS NOT NULL
        Rule 2: priority IN ('HIGH', 'MEDIUM', 'LOW', 'CRITICAL')
      - Split into:
        `silver_valid`: rows satisfying ALL rules
        `quarantine`: rows failing at least one rule, with column `violation_reason`
    Return (silver_valid, quarantine).
    """
    raise NotImplementedError


def build_gold_ticket_metrics(silver_df: DataFrame) -> DataFrame:
    """Task 3. Build Gold summary materialized view.

    TODO: Aggregate by `priority`:
      - `ticket_count`: count of ticket_id
      - `unique_customers`: distinct count of customer_id
    Order by `ticket_count` descending.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 36 — Declarative Pipelines & Expectations Engine")
    spark = get_spark("day36", shuffle_partitions=4)

    bronze = None
    silver = None
    quarantine = None

    def t1():
        nonlocal bronze
        bronze = build_bronze_tickets(spark)
        assert_equal("_ingest_ts" in bronze.columns, True)
        assert_equal("_source_file" in bronze.columns, True)
        assert_equal(bronze.count() > 0, True)
        print(f"       Bronze ingested {bronze.count()} raw ticket records.")

    def t2():
        nonlocal silver, quarantine
        silver, quarantine = parse_and_apply_expectations(bronze)
        assert_equal(silver.filter("ticket_id IS NULL").count(), 0)
        assert_equal(silver.count() > 0, True)
        assert_equal(quarantine.count() > 0, True, "Dirty tickets file must have quarantined records")
        assert_equal("violation_reason" in quarantine.columns, True)
        print(f"       Silver passed: {silver.count()} rows | Quarantined: {quarantine.count()} defective rows")

    def t3():
        gold = build_gold_ticket_metrics(silver)
        assert_equal(gold.columns, ["priority", "ticket_count", "unique_customers"])
        assert_equal(gold.count() > 0, True)
        p = gold.first()
        print(f"       Gold Top Priority: {p['priority']} ({p['ticket_count']} tickets, {p['unique_customers']} customers)")

    for name, fn in [
        ("1. bronze raw ingest with metadata", t1),
        ("2. silver expectations engine & quarantine split", t2),
        ("3. gold business aggregation view", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
