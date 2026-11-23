"""Day 39 — solutions."""

from __future__ import annotations

import csv
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402
from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition  # noqa: E402

import exercises.day39_custom_python_datasource as ex  # noqa: E402
from src.spark_utils import path  # noqa: E402


@dataclass
class CsvFilePartition(InputPartition):
    filepath: str


class SuppliersCsvReader(DataSourceReader):

    def __init__(self, filepath: str):
        self.filepath = filepath

    def partitions(self):
        return [CsvFilePartition(self.filepath)]

    def read(self, partition: CsvFilePartition):
        with open(partition.filepath, mode="r", encoding="utf-8") as f:
            reader = csv.reader(f)
            header_row = next(reader, None)  # skip header
            for row in reader:
                if not row or len(row) < 4:
                    continue
                try:
                    s_id = int(row[0].strip())
                    name = row[1].strip()
                    country = row[2].strip()
                    email = row[3].strip()
                    yield (s_id, name, country, email)
                except Exception:
                    continue


class SuppliersDataSource(DataSource):

    @classmethod
    def name(cls) -> str:
        return "raw_suppliers"

    def schema(self) -> str:
        return "supplier_id INT, supplier_name STRING, country STRING, contact_email STRING"

    def reader(self, schema) -> DataSourceReader:
        csv_path = path("raw", "suppliers.csv")
        return SuppliersCsvReader(csv_path)


def register_suppliers_csv_datasource(spark: SparkSession) -> None:
    spark.dataSource.register(SuppliersDataSource)


def query_custom_suppliers_source(spark: SparkSession) -> DataFrame:
    return spark.read.format("raw_suppliers").load()


def aggregate_by_country(suppliers_df: DataFrame) -> DataFrame:
    return (
        suppliers_df.groupBy("country")
        .agg(F.count("supplier_id").alias("supplier_count"))
        .orderBy(F.col("supplier_count").desc(), F.col("country").asc())
    )


ex.register_suppliers_csv_datasource = register_suppliers_csv_datasource
ex.query_custom_suppliers_source = query_custom_suppliers_source
ex.aggregate_by_country = aggregate_by_country

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark 4.0's Custom Python Data Source API is a gamechanger for proprietary formats:
    - Instead of writing hundreds of lines of Java/Scala DSv2 boilerplate and compiling a JAR,
      you implement `DataSource`, `DataSourceReader`, and `InputPartition` in pure Python.
    - Python standard library modules (`csv`, `sqlite3`, `requests`, `boto3`) run directly inside
      the reader's `read(partition)` stream on executor workers.
    - End users query it via familiar `spark.read.format("raw_suppliers").load()`.
""")
