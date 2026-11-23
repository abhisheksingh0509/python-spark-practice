"""Day 39 — Spark 4.3 Custom Python Data Sources (`pyspark.sql.datasource`).

Run:  python exercises/day39_custom_python_datasource.py

Spark 4.0/4.3 native Python Data Source API:
  * Subclass `pyspark.sql.datasource.DataSource`
  * Subclass `pyspark.sql.datasource.DataSourceReader`
  * Subclass `pyspark.sql.datasource.InputPartition`
  * Register via `spark.dataSource.register(CustomSource)`
  * Load via `spark.read.format("custom_name").load()`
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402
from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark  # noqa: E402


def build_and_register_python_datasource(spark: SparkSession):
    """Task 1. Define a native Spark Python DataSource named 'synthetic_metrics':
    Schema: 'id INT, metric_name STRING, value DOUBLE'
    It emits 5 synthetic records:
      (1, "cpu_usage", 42.5)
      (2, "memory_free", 8192.0)
      (3, "disk_iops", 1200.0)
      (4, "network_in", 450.0)
      (5, "network_out", 320.0)

    Register it with `spark.dataSource.register(SyntheticMetricsSource)`.
    """
    raise NotImplementedError


def read_from_custom_datasource(spark: SparkSession) -> DataFrame:
    """Task 2. Load data from the registered custom Python DataSource:
    `spark.read.format("synthetic_metrics").load()`.
    Return the loaded DataFrame.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 39 — Spark 4.3 Custom Python Data Sources")
    spark = get_spark("day39", shuffle_partitions=2)

    def t1_t2():
        build_and_register_python_datasource(spark)
        df = read_from_custom_datasource(spark)
        assert_equal(df.columns, ["id", "metric_name", "value"])
        assert_equal(df.count(), 5)
        first_row = df.filter("id = 1").first()
        assert_equal(first_row["metric_name"], "cpu_usage")
        assert_equal(first_row["value"], 42.5)
        print("       Successfully read 5 rows from pure Python DataSource via spark.read.format()!")

    for name, fn in [
        ("1 & 2. native python datasource registration and reading", t1_t2),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
