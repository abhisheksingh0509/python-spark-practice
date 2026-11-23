"""Day 39 — solutions."""

from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition  # noqa: E402

import exercises.day39_custom_python_datasource as ex  # noqa: E402


@dataclass
class SimplePartition(InputPartition):
    part_id: int


class SyntheticMetricsReader(DataSourceReader):

    def partitions(self):
        return [SimplePartition(0)]

    def read(self, partition):
        yield (1, "cpu_usage", 42.5)
        yield (2, "memory_free", 8192.0)
        yield (3, "disk_iops", 1200.0)
        yield (4, "network_in", 450.0)
        yield (5, "network_out", 320.0)


class SyntheticMetricsSource(DataSource):

    @classmethod
    def name(cls) -> str:
        return "synthetic_metrics"

    def schema(self) -> str:
        return "id INT, metric_name STRING, value DOUBLE"

    def reader(self, schema) -> DataSourceReader:
        return SyntheticMetricsReader()


def build_and_register_python_datasource(spark: SparkSession):
    spark.dataSource.register(SyntheticMetricsSource)


def read_from_custom_datasource(spark: SparkSession) -> DataFrame:
    return spark.read.format("synthetic_metrics").load()


ex.build_and_register_python_datasource = build_and_register_python_datasource
ex.read_from_custom_datasource = read_from_custom_datasource

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark's Python Data Source API completely eliminates the need for Java DSv2 wrappers.
  * `partitions()` runs on the driver: divides ingestion tasks into serializable `InputPartition`s.
  * `read(partition)` runs on executor workers: streams rows or Arrow batches directly into Spark.
  * Connect proprietary file formats, Python REST clients, or custom internal stores in ~30 lines.
""")
