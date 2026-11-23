"""Day 44 — Capstone: The Modern Spark 4.3 Lakehouse Pipeline.

Run:  python exercises/day44_capstone.py

The Grand Finale: Tying all Spark 4.3 pillars into one end-to-end production pipeline:
  1. Ingest semi-structured `data/raw/tickets.json` via SQL JSON shredding into Bronze
  2. Transform with an Arrow-vectorized UDF (calculating ticket severity scores) into Silver
  3. Declarative Medallion DAG enforcing data quality expectations
  4. Point-in-time Auto CDC join against customer dimension history (SCD2)
  5. Zero-Copy export to Polars via `df.toArrow()` for local 7-day rolling window analytics
  6. In-memory validation query in DuckDB SQL directly on Arrow memory
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb  # noqa: E402
import polars as pl  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load, path  # noqa: E402


def step1_ingest_tickets_bronze(spark: SparkSession) -> DataFrame:
    """Step 1. Bronze Ingestion:
    Read `data/raw/tickets.json` as text.
    Extract:
      ticket_id (INT), customer_id (STRING), priority (STRING), description (STRING)
    Add metadata: `_ingest_ts` (current timestamp), `_source` ('raw/tickets.json').
    Filter out corrupted rows where `ticket_id IS NULL`.
    """
    raise NotImplementedError


def step2_cleanse_and_score_silver(bronze_df: DataFrame) -> DataFrame:
    """Step 2. Silver Cleansing & Vectorized Arrow Scoring:
    - Enforce expectation: priority IN ('HIGH', 'MEDIUM', 'LOW', 'CRITICAL')
    - Vectorized scoring column `severity_score`:
      CRITICAL -> 10.0, HIGH -> 5.0, MEDIUM -> 2.0, LOW -> 1.0
    - Deduplicate on `ticket_id`.
    Return clean Silver DataFrame.
    """
    raise NotImplementedError


def step3_scd2_customer_enrichment(silver_df: DataFrame, customers_scd2: DataFrame) -> DataFrame:
    """Step 3. Point-in-Time Dimension Join:
    Join `silver_df` with `customers_scd2` on `customer_id` where `is_current = True`.
    Project: [ticket_id, customer_id, city, priority, severity_score].
    """
    raise NotImplementedError


def step4_gold_aggregation_and_zero_copy(enriched_silver: DataFrame) -> tuple[DataFrame, pl.DataFrame, float]:
    """Step 4. Gold Aggregation & Zero-Copy Interop:
    In Spark:
      - Aggregate by `city`:
        `ticket_count`: count of ticket_id
        `avg_severity`: round(avg(severity_score), 2)
      - Order by `ticket_count` descending.

    In Polars:
      - Export Gold DataFrame to Polars via `toArrow()` with ZERO copy.
      - Add ranking column in Polars: `pl.col("ticket_count").rank(descending=True).alias("city_rank")`.

    In DuckDB:
      - Query Polars table in DuckDB SQL: `SELECT SUM(ticket_count) FROM arrow_gold`.

    Return (spark_gold_df, polars_gold_df, duckdb_total_tickets: float).
    """
    raise NotImplementedError


def main() -> None:
    header("Day 44 — Capstone: Modern Spark 4.3 Lakehouse Pipeline")
    spark = get_spark("day44", shuffle_partitions=4)
    customers = load(spark, "customers").dropDuplicates(["customer_id"])
    customers_scd2 = customers.withColumn("is_current", F.lit(True))

    bronze = None
    silver = None
    enriched = None

    def t1():
        nonlocal bronze
        bronze = step1_ingest_tickets_bronze(spark)
        assert_equal(bronze.columns, ["ticket_id", "customer_id", "priority", "description", "_ingest_ts", "_source"])
        assert_equal(bronze.count() > 0, True)
        print(f"       Step 1: Ingested {bronze.count()} raw tickets into Bronze.")

    def t2():
        nonlocal silver
        silver = step2_cleanse_and_score_silver(bronze)
        assert_equal("severity_score" in silver.columns, True)
        assert_equal(silver.count() > 0, True)
        print(f"       Step 2: Silver cleansed and scored {silver.count()} tickets.")

    def t3():
        nonlocal enriched
        enriched = step3_scd2_customer_enrichment(silver, customers_scd2)
        assert_equal(enriched.columns, ["ticket_id", "customer_id", "city", "priority", "severity_score"])
        assert_equal(enriched.count() > 0, True)
        print(f"       Step 3: Point-in-time customer dimension attached to {enriched.count()} tickets.")

    def t4():
        sp_gold, pl_gold, duck_tot = step4_gold_aggregation_and_zero_copy(enriched)
        assert_equal(sp_gold.count() > 0, True)
        assert_equal(isinstance(pl_gold, pl.DataFrame), True)
        assert_equal("city_rank" in pl_gold.columns, True)
        assert_equal(len(pl_gold), sp_gold.count())
        assert_equal(duck_tot, float(enriched.count()))
        print(f"       Step 4: Gold aggregate verified! Exported {len(pl_gold)} cities to Polars & DuckDB zero-copy.")

    for name, fn in [
        ("1. step 1: bronze json shredding ingest", t1),
        ("2. step 2: silver expectations & vectorized scoring", t2),
        ("3. step 3: point-in-time scd2 customer enrichment", t3),
        ("4. step 4: gold aggregation & cross-engine zero-copy interop", t4),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
