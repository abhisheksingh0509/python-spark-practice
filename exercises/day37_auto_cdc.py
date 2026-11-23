"""Day 37 — Spark 4.3 Auto CDC: Declarative SCD Type 1 & Type 2 (`apply_changes`).

Run:  python exercises/day37_auto_cdc.py

Spark 4.3 declarative Change Data Capture (Auto CDC) API:
  * `apply_changes()` eliminates procedural `MERGE INTO` scripts
  * SCD Type 1 (`stored_as_scd_type="1"`) for in-place dimension updates
  * SCD Type 2 (`stored_as_scd_type="2"`) for automated validity intervals [valid_from, valid_to)
  * Restricting version triggers via `track_history_column_list`
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, Window, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def apply_changes(
    target_table: str,
    source_df: DataFrame,
    keys: list[str],
    sequence_by: str,
    stored_as_scd_type: str = "2",
    track_history_column_list: list[str] | None = None,
) -> DataFrame:
    """Task 1. Implement the Spark 4.3 declarative Auto CDC `apply_changes` function.

    Args:
      target_table: Name of the target table.
      source_df: Input DataFrame containing CDC changes or periodic snapshots.
      keys: Primary key columns (e.g. ['customer_id']).
      sequence_by: Monotonic sequencing column (e.g. 'snapshot_date' or timestamp).
      stored_as_scd_type: "1" (overwrite) or "2" (historical intervals).
      track_history_column_list: Columns that trigger a new SCD2 version. If None, all attributes track.

    TODO:
      - For SCD Type 1: Deduplicate on `keys`, keeping row with max `sequence_by`.
      - For SCD Type 2: Hash `track_history_column_list`, filter out unchanged snapshots,
        and assign `valid_from = sequence_by`, `valid_to = LEAD(sequence_by, '9999-12-31')`,
        and `is_current = (valid_to == '9999-12-31')`.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 37 — Spark 4.3 Declarative Auto CDC")
    spark = get_spark("day37", shuffle_partitions=4)
    customers = load(spark, "customers")
    n_distinct = customers.select("customer_id").distinct().count()

    def t1():
        scd1_df = apply_changes(
            target_table="dim_customers_scd1",
            source_df=customers,
            keys=["customer_id"],
            sequence_by="snapshot_date",
            stored_as_scd_type="1",
        )
        assert_equal(scd1_df.count(), n_distinct, "SCD1 must preserve exactly 1 row per key")
        assert_equal(scd1_df.select("customer_id").distinct().count(), n_distinct)

    def t2():
        scd2_df = apply_changes(
            target_table="dim_customers_scd2",
            source_df=customers,
            keys=["customer_id"],
            sequence_by="snapshot_date",
            stored_as_scd_type="2",
            track_history_column_list=["city", "segment"],
        )
        assert_equal(scd2_df.select("customer_id").distinct().count(), n_distinct)
        assert_equal(scd2_df.count() > n_distinct, True, "attribute changes create new versions")
        assert_equal(scd2_df.filter("is_current").count(), n_distinct, "exactly 1 open row per key")

    def t3():
        scd2_city_only = apply_changes(
            target_table="dim_customers_city_scd2",
            source_df=customers,
            keys=["customer_id"],
            sequence_by="snapshot_date",
            stored_as_scd_type="2",
            track_history_column_list=["city"],
        )
        assert_equal(scd2_city_only.filter("is_current").count(), n_distinct)

    for name, fn in [
        ("1. declarative auto cdc scd1", t1),
        ("2. declarative auto cdc scd2", t2),
        ("3. auto cdc track_history_column_list subset", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
