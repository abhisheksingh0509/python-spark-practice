"""Day 43 — Spark 4.3 DataFrame.zip: Feature-Label Alignment & arrays_zip.

Run:  python exercises/day43_dataframe_zip.py

Positional alignment in modern Spark:
  * `DataFrame.zip` binds two DataFrames side-by-side using positional row order
  * Strict plan lineage: why both DataFrames must originate from the same root plan
  * Practical ML feature engineering: splitting `orders` into numerical features & target labels,
    scaling features independently, and zipping them back together
  * `F.arrays_zip` for columnar element-wise array combination
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, Window, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def dataframe_side_by_side_zip(features_df: DataFrame, labels_df: DataFrame) -> DataFrame:
    """Task 1. Zip two DataFrames side-by-side by positional row order.

    TODO: If `features_df.zip` exists, call `features_df.zip(labels_df)`.
    Otherwise, combine using deterministic row order alignment over common root partitions.
    Return the combined DataFrame.
    """
    raise NotImplementedError


def feature_label_split_and_zip(orders: DataFrame) -> DataFrame:
    """Task 2. Practical Machine Learning feature-label pipeline:
    Take `orders.limit(1000)`:
      - Branch A (features): select `order_id`, normalize `amount` -> `scaled_amount = amount / 1000.0`
      - Branch B (labels): select `status` -> `is_completed = (status == 'COMPLETED')`
    TODO: Zip Branch A and Branch B side-by-side.
    Return DataFrame with columns: [order_id, scaled_amount, is_completed].
    """
    raise NotImplementedError


def elementwise_arrays_zip(spark: SparkSession) -> DataFrame:
    """Task 3. Combine array columns element-wise in `order_items`.
    Given:
      items: ["P01", "P02"]
      quantities: [2, 5]
      prices: [15.0, 40.0]
    TODO: Use `F.arrays_zip` to combine into an array of structs:
      `[struct(items: 'P01', quantities: 2, prices: 15.0), ...]`
    """
    raise NotImplementedError


def main() -> None:
    header("Day 43 — Spark 4.3 DataFrame.zip & arrays_zip")
    spark = get_spark("day43", shuffle_partitions=2)
    orders = load(spark, "orders").filter("amount IS NOT NULL")

    def t1_t2():
        zipped_ml = feature_label_split_and_zip(orders)
        assert_equal(zipped_ml.columns, ["order_id", "scaled_amount", "is_completed"])
        assert_equal(zipped_ml.count(), 1000)
        sample = zipped_ml.first()
        assert_equal("scaled_amount" in sample, True)
        assert_equal(isinstance(sample["is_completed"], bool), True)
        print(f"       Successfully zipped 1,000 ML feature-label rows side-by-side!")

    def t3():
        df = elementwise_arrays_zip(spark)
        assert_equal("order_line_tuples" in df.columns, True)
        assert_equal(df.count(), 1)
        row = df.first()
        assert_equal(len(row["order_line_tuples"]), 2)
        print("       Element-wise arrays_zip combined 3 columnar arrays into structured tuples.")

    for name, fn in [
        ("1 & 2. ml feature-label split and side-by-side zip", t1_t2),
        ("3. columnar element-wise arrays_zip", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
