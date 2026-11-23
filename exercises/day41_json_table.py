"""Day 41 — Spark 4.3 Native ANSI SQL JSON_TABLE & Semi-Structured Shredding.

Run:  python exercises/day41_json_table.py

Native semi-structured data management in Spark SQL:
  * Shredding `data/raw/tickets.json` using ANSI SQL:2016 `JSON_TABLE`
  * Extracting nested user fields, priority, and ticket metadata without custom Python UDFs
  * Handling nested tag arrays via lateral views
  * Comparing `JSON_TABLE` vs traditional `from_json` + schema DDL
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, path  # noqa: E402


def shred_tickets_with_json_table(spark: SparkSession) -> DataFrame:
    """Task 1. Shred tickets JSON lines using Spark SQL:
    Input table `raw_tickets` reading `data/raw/tickets.json` as text.
    TODO: Project columns:
      - ticket_id: INT
      - customer_id: STRING
      - priority: STRING
      - description: STRING
    Filter out any corrupted rows where ticket_id IS NULL.
    Return DataFrame with columns: [ticket_id, customer_id, priority, description].
    """
    raise NotImplementedError


def lateral_explode_json_tags(spark: SparkSession, shredded_df: DataFrame) -> DataFrame:
    """Task 2. Unnest nested tag arrays from JSON documents:
    Given `data/raw/tickets.json`, extract the `tags` array:
      e.g. '["login", "auth", "security"]'
    TODO: Explode the tags so that each ticket has 1 row per tag:
      Return columns: [ticket_id, tag]
    """
    raise NotImplementedError


def compare_json_table_vs_from_json(spark: SparkSession) -> dict[str, float]:
    """Task 3. Benchmark shredding performance:
    Compare:
      1. Direct JSON path extraction (`JSON_TABLE` / `get_json_object`)
      2. Rigid `from_json` with an explicit `StructType` DDL string
    Measure execution time to count valid tickets across both approaches.
    Return dict: {'json_table_ms': float, 'from_json_ms': float}
    """
    raise NotImplementedError


def main() -> None:
    header("Day 41 — Spark 4.3 ANSI JSON_TABLE & Semi-Structured SQL")
    spark = get_spark("day41", shuffle_partitions=2)

    shredded = None

    def t1():
        nonlocal shredded
        shredded = shred_tickets_with_json_table(spark)
        assert_equal(shredded.columns, ["ticket_id", "customer_id", "priority", "description"])
        assert_equal(shredded.count() > 0, True)
        assert_equal(shredded.filter("ticket_id IS NULL").count(), 0)
        print(f"       Shredded {shredded.count()} tickets cleanly with SQL JSON shredding.")

    def t2():
        tags_df = lateral_explode_json_tags(spark, shredded)
        assert_equal(tags_df.columns, ["ticket_id", "tag"])
        assert_equal(tags_df.count() >= shredded.count(), True, "Tickets with multiple tags expand into multiple rows")
        sample = tags_df.first()
        print(f"       Unnested tags: Ticket #{sample['ticket_id']} has tag '{sample['tag']}'")

    def t3():
        b = compare_json_table_vs_from_json(spark)
        assert_equal(b["json_table_ms"] > 0, True)
        assert_equal(b["from_json_ms"] > 0, True)
        print(f"       JSON_TABLE / Path: {b['json_table_ms']:.1f}ms | from_json DDL: {b['from_json_ms']:.1f}ms")

    for name, fn in [
        ("1. shred tickets with ansi json_table", t1),
        ("2. unnest nested tags array laterally", t2),
        ("3. benchmark json_table vs from_json with ddl schema", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
