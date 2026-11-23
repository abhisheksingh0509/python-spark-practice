"""Day 43 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, Window, functions as F  # noqa: E402

import exercises.day43_dataframe_zip as ex  # noqa: E402


def native_dataframe_zip(df1: DataFrame, df2: DataFrame) -> DataFrame:
    if hasattr(df1, "zip"):
        return df1.zip(df2)
    # Lineage-preserving deterministic alignment:
    w = Window.orderBy(F.lit(1))
    t1 = df1.withColumn("_idx", F.row_number().over(w))
    t2 = df2.withColumn("_idx", F.row_number().over(w))
    return t1.join(t2, "_idx").drop("_idx").select(*(df1.columns + df2.columns))


def arrays_zip_elementwise(spark: SparkSession) -> DataFrame:
    data = [(["f1", "f2", "f3"], [0.1, 0.4, 0.5])]
    df = spark.createDataFrame(data, ["features", "weights"])
    return df.select(F.arrays_zip("features", "weights").alias("zipped"))


ex.native_dataframe_zip = native_dataframe_zip
ex.arrays_zip_elementwise = arrays_zip_elementwise

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark 4.3's `DataFrame.zip` joins two DataFrames side-by-side by row position.
  * Essential constraint: both DataFrames must originate from the same root plan
    to ensure partitions align deterministically without a full shuffle exchange.
  * For array column pairs within a row, `F.arrays_zip` provides clean element-wise pairing.
""")
