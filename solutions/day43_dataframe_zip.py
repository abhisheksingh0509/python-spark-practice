"""Day 43 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, Window, functions as F  # noqa: E402

import exercises.day43_dataframe_zip as ex  # noqa: E402


def dataframe_side_by_side_zip(features_df: DataFrame, labels_df: DataFrame) -> DataFrame:
    if hasattr(features_df, "zip"):
        return features_df.zip(labels_df)

    # Lineage-preserving deterministic alignment:
    w = Window.orderBy(F.lit(1))
    t1 = features_df.withColumn("_idx", F.row_number().over(w))
    t2 = labels_df.withColumn("_idx", F.row_number().over(w))
    return t1.join(t2, "_idx").drop("_idx").select(*(features_df.columns + labels_df.columns))


def feature_label_split_and_zip(orders: DataFrame) -> DataFrame:
    base = orders.limit(1000).repartition(1)

    # Branch A: Features
    features = base.select(
        "order_id",
        F.round(F.col("amount") / 1000.0, 4).alias("scaled_amount"),
    )

    # Branch B: Labels
    labels = base.select(
        (F.col("status") == "COMPLETED").alias("is_completed"),
    )

    return dataframe_side_by_side_zip(features, labels)


def elementwise_arrays_zip(spark: SparkSession) -> DataFrame:
    data = [(["P01", "P02"], [2, 5], [15.0, 40.0])]
    schema = "items array<string>, quantities array<int>, prices array<double>"
    df = spark.createDataFrame(data, schema=schema)
    return df.select(
        F.arrays_zip("items", "quantities", "prices").alias("order_line_tuples")
    )


ex.dataframe_side_by_side_zip = dataframe_side_by_side_zip
ex.feature_label_split_and_zip = feature_label_split_and_zip
ex.elementwise_arrays_zip = elementwise_arrays_zip

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark 4.3's `DataFrame.zip` combines two DataFrames side-by-side by row position.
  * In ML feature engineering (Task 2), this is standard: you transform numerical features
    and target labels along separate branches, then stitch them side-by-side for training.
  * Never use `monotonically_increasing_id()` for zipping across independently shuffled datasets:
    the upper 33 bits encode partition IDs, so partitions with differing row distributions will
    mismatch or drop rows entirely!
  * For array attributes inside a single row, `F.arrays_zip` merges them into structured tuples.
""")
