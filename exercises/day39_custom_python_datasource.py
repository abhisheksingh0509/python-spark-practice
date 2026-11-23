"""Day 39 — Custom Python Data Sources: Parsing Messy CSV Files (`pyspark.sql.datasource`).

Run:  python exercises/day39_custom_python_datasource.py

Spark 4.0/4.3 Custom Python Data Source API:
  * Implementing a pure Python connector to ingest `data/raw/suppliers.csv`
  * Handling tricky CSV quoting and ragged rows inside `DataSourceReader.read(partition)`
  * Registering the connector with `spark.dataSource.register("raw_suppliers")`
  * Querying the custom source directly via `spark.read.format("raw_suppliers").load()`
"""

from __future__ import annotations

import csv
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402
from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, path  # noqa: E402


def register_suppliers_csv_datasource(spark: SparkSession) -> None:
    """Task 1. Define and register a custom Python DataSource for `data/raw/suppliers.csv`.

    Schema:
      supplier_id INT, supplier_name STRING, country STRING, contact_email STRING

    TODO:
      - Define an `InputPartition` carrying the filepath `path("raw", "suppliers.csv")`.
      - In `DataSourceReader.read(partition)`:
        Use Python's built-in `csv.reader` with `delimiter=','` and `quotechar='"'`
        to parse each row, skipping header, and yield (int(id), name, country, email).
      - In `DataSource.schema(self)`: return the schema DDL string.
      - Register with `spark.dataSource.register("raw_suppliers", SuppliersDataSource)`.
    """
    raise NotImplementedError


def query_custom_suppliers_source(spark: SparkSession) -> DataFrame:
    """Task 2. Read from the custom data source using the standard DataFrameReader:
      `spark.read.format("raw_suppliers").load()`
    Return the loaded DataFrame.
    """
    raise NotImplementedError


def aggregate_by_country(suppliers_df: DataFrame) -> DataFrame:
    """Task 3. Run a Spark SQL aggregation on the custom data source:
    Count suppliers per `country`, order by count descending, then country ascending.
    Return the aggregation DataFrame.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 39 — Custom Python Data Sources on Messy CSV")
    spark = get_spark("day39", shuffle_partitions=2)

    def t1_t2():
        register_suppliers_csv_datasource(spark)
        df = query_custom_suppliers_source(spark)
        assert_equal(df.columns, ["supplier_id", "supplier_name", "country", "contact_email"])
        assert_equal(df.count() > 0, True)
        sample = df.filter("supplier_id = 1").first()
        assert_equal(sample["supplier_id"], 1)
        assert_equal(len(sample["supplier_name"]) > 0, True)
        print(f"       Custom Python DataSource successfully ingested {df.count()} suppliers!")

    def t3():
        df = query_custom_suppliers_source(spark)
        agg = aggregate_by_country(df)
        assert_equal(agg.columns, ["country", "supplier_count"])
        assert_equal(agg.count() > 0, True)
        top = agg.first()
        print(f"       Top supplier country: {top['country']} ({top['supplier_count']} suppliers)")

    for name, fn in [
        ("1 & 2. custom python datasource registration & reading", t1_t2),
        ("3. spark sql aggregation on custom python source", t3),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
