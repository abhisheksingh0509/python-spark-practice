"""Day 37 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, Window, functions as F  # noqa: E402

import exercises.day37_auto_cdc as ex  # noqa: E402


def apply_changes(
    target_table: str,
    source_df: DataFrame,
    keys: list[str],
    sequence_by: str,
    stored_as_scd_type: str = "2",
    track_history_column_list: list[str] | None = None,
) -> DataFrame:
    if stored_as_scd_type == "1":
        w = Window.partitionBy(*keys).orderBy(F.col(sequence_by).desc())
        return (
            source_df.withColumn("_rn", F.row_number().over(w))
            .filter("_rn = 1")
            .drop("_rn")
        )

    # SCD Type 2
    track_cols = track_history_column_list or [c for c in source_df.columns if c not in keys + [sequence_by]]
    parts = [F.coalesce(F.trim(F.col(c).cast("string")), F.lit("<null>")) for c in track_cols]
    hashed = source_df.withColumn("_hash", F.sha2(F.concat_ws("||", *parts), 256))

    w = Window.partitionBy(*keys).orderBy(sequence_by)
    changes = (
        hashed.withColumn("_prev_hash", F.lag("_hash").over(w))
        .filter(F.col("_prev_hash").isNull() | (F.col("_prev_hash") != F.col("_hash")))
    )

    versioned = (
        changes.withColumn("valid_from", F.col(sequence_by))
        .withColumn(
            "valid_to",
            F.coalesce(F.lead(sequence_by).over(w), F.to_date(F.lit("9999-12-31"))),
        )
        .withColumn("is_current", F.col("valid_to") == F.to_date(F.lit("9999-12-31")))
    )

    result_cols = keys + track_cols + ["valid_from", "valid_to", "is_current"]
    return versioned.select(*result_cols)


ex.apply_changes = apply_changes

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark 4.3's Auto CDC replaces error-prone procedural `MERGE INTO` SQL:
    ```python
    dlt.apply_changes(
        target="dim_customer",
        source="customer_cdc_stream",
        keys=["customer_id"],
        sequence_by="change_ts",
        stored_as_scd_type="2",
        track_history_column_list=["city", "segment"]
    )
    ```
  * In SCD1, updates overwrite in place, preserving latest dimension state.
  * In SCD2, half-open intervals [valid_from, valid_to) are managed automatically.
  * Specifying `track_history_column_list` avoids splintering rows on non-critical updates.
""")
