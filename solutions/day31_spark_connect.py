"""Day 31 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

import exercises.day31_spark_connect as ex  # noqa: E402


def connect_session_spec(remote_url: str = "sc://localhost:15002") -> dict[str, str]:
    return {
        "remote": remote_url,
        "channel": "gRPC",
        "result_format": "Arrow",
    }


def plan_to_protobuf_concept(df: DataFrame) -> dict[str, str]:
    try:
        plan_str = df._jdf.queryExecution().logical().toString()
    except Exception:
        plan_str = str(df)
    snippet = plan_str.strip().split("\n")[0]
    return {
        "plan_type": "LogicalPlan",
        "plan_snippet": snippet,
    }


def roundtrip_arrow(spark: SparkSession, df: DataFrame) -> DataFrame:
    # Spark 4.0 native toArrow() extracts Arrow RecordBatches directly
    arrow_table = df.toArrow()
    # Spark 4.0 createDataFrame accepts a PyArrow Table natively
    return spark.createDataFrame(arrow_table)


def verify_connect_client_module() -> bool:
    try:
        import pyspark.sql.connect  # noqa: F401
        return True
    except ImportError:
        return False


def connect_feature_matrix() -> dict[str, bool]:
    return {
        "dataframe_api": True,
        "sql_queries": True,
        "arrow_udf": True,
        "direct_jvm_spark_context": False,
        "rdd_manipulation": False,
    }


ex.connect_session_spec = connect_session_spec
ex.plan_to_protobuf_concept = plan_to_protobuf_concept
ex.roundtrip_arrow = roundtrip_arrow
ex.verify_connect_client_module = verify_connect_client_module
ex.connect_feature_matrix = connect_feature_matrix

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Spark Connect is client-server: your Python client does NOT need Java or a JVM locally!
  * Client sends unresolved logical plans over gRPC encoded as Protobuf.
  * Server (the Spark driver) handles analysis, optimization (Catalyst), planning, and execution.
  * Results stream back as Apache Arrow RecordBatches.
  * Direct JVM SparkContext or raw RDD operations are not part of Connect; everything is
    built around the DataFrame and SQL abstraction.
""")
