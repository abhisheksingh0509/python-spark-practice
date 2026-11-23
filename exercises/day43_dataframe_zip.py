"""Day 43 — Spark 4.3 DataFrame.zip & Positional Alignment.

Run:  python exercises/day43_dataframe_zip.py

Spark 4.3 DataFrame APIs:
  * `DataFrame.zip` joins two DataFrames side-by-side using positional row alignment
  * Strict plan lineage: requires identical root plans & partitioning
  * `arrays_zip` function for combining array columns element-wise
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark  # noqa: E402


def native_dataframe_zip(df1: DataFrame, df2: DataFrame) -> DataFrame:
    """Task 1. Zip two DataFrames side-by-side using Spark 4.3's native `df1.zip(df2)`.

    TODO: If `df1.zip` is available, call `df1.zip(df2)`.
    Return the combined DataFrame containing all columns from both.
    """
    raise NotImplementedError


def arrays_zip_elementwise(spark: SparkSession) -> DataFrame:
    """Task 2. Combine array columns element-wise within a row using `F.arrays_zip`.
    Given:
      features: ["f1", "f2", "f3"]
      weights: [0.1, 0.4, 0.5]
    Output column `zipped` containing array of structs (features, weights).
    """
    raise NotImplementedError


def main() -> None:
    header("Day 43 — Spark 4.3 DataFrame.zip")
    spark = get_spark("day43", shuffle_partitions=1)

    def t1():
        base = spark.range(5).repartition(1)
        d1 = base.select(F.col("id").alias("feat_a"))
        d2 = base.select((F.col("id") * 10).alias("feat_b"))
        zipped = native_dataframe_zip(d1, d2)
        assert_equal(zipped.columns, ["feat_a", "feat_b"])
        assert_equal(zipped.count(), 5)
        row = zipped.first()
        assert_equal(row["feat_a"], 0)
        assert_equal(row["feat_b"], 0)
        print("       Successfully executed DataFrame.zip side-by-side!")

    def t2():
        df = arrays_zip_elementwise(spark)
        assert_equal("zipped" in df.columns, True)
        assert_equal(df.count(), 1)

    for name, fn in [
        ("1. native dataframe.zip side-by-side", t1),
        ("2. arrays_zip element-wise", t2),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
