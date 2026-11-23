"""Day 31 — Spark Connect: The Decoupled Client-Server Architecture.

Run:  python exercises/day31_spark_connect.py

Spark Connect decouples the client application from the Spark cluster driver.
The client generates an unresolved logical plan (Protobuf), sends it over gRPC,
and receives results back in Apache Arrow batches.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def connect_session_spec(remote_url: str = "sc://localhost:15002") -> dict[str, str]:
    """Task 1. Build a spec dictionary showing how a Spark Connect session is configured.

    TODO: In Spark Connect, rather than master("local[*]"), the connection string is
    specified via `.remote("sc://<host>:<port>")`. Return a dict with keys:
      'remote': remote_url
      'channel': 'gRPC'
      'result_format': 'Arrow'
    """
    raise NotImplementedError


def plan_to_protobuf_concept(df: DataFrame) -> dict[str, str]:
    """Task 2. Inspect the logical plan that gets serialized to Protobuf.

    TODO: In Spark Connect, the client transmits the unresolved logical plan.
    Extract the plan representation using `df._jdf.queryExecution().logical().toString()`
    (or string representation) and return a dict:
      'plan_type': 'LogicalPlan',
      'plan_snippet': first line of the plan string
    """
    raise NotImplementedError


def roundtrip_arrow(spark: SparkSession, df: DataFrame) -> DataFrame:
    """Task 3. Test Spark 4.0's native Arrow round-trip.

    TODO: Extract data from `df` as a PyArrow Table via `df.toArrow()`,
    then reconstruct a Spark DataFrame using `spark.createDataFrame(arrow_table)`.
    Return the reconstructed DataFrame.
    """
    raise NotImplementedError


def verify_connect_client_module() -> bool:
    """Task 4. Verify that the Spark Connect module is available in PySpark.

    TODO: Check if `pyspark.sql.connect` is importable.
    Return True if import succeeds, False otherwise.
    """
    raise NotImplementedError


def connect_feature_matrix() -> dict[str, bool]:
    """Task 5. Return the capability matrix for Spark Connect vs Classic.

    TODO: Return a dict mapping capabilities to booleans for Spark Connect support:
      'dataframe_api': True
      'sql_queries': True
      'arrow_udf': True
      'direct_jvm_spark_context': False
      'rdd_manipulation': False
    """
    raise NotImplementedError


def main() -> None:
    header("Day 31 — Spark Connect Architecture")
    spark = get_spark("day31", shuffle_partitions=4)
    orders = load(spark, "orders").limit(100)

    def t1():
        spec = connect_session_spec()
        assert_equal(spec["remote"], "sc://localhost:15002", "remote url")
        assert_equal(spec["channel"], "gRPC", "protocol")
        assert_equal(spec["result_format"], "Arrow", "serde")

    def t2():
        plan_info = plan_to_protobuf_concept(orders)
        assert_equal(plan_info["plan_type"], "LogicalPlan")
        assert_equal(len(plan_info["plan_snippet"]) > 0, True)

    def t3():
        reconstructed = roundtrip_arrow(spark, orders)
        assert_equal(reconstructed.count(), orders.count(), "row count preserved")
        assert_equal(reconstructed.columns, orders.columns, "columns preserved")

    def t4():
        available = verify_connect_client_module()
        assert_equal(available, True, "connect module should be importable in Spark 4.x")

    def t5():
        matrix = connect_feature_matrix()
        assert_equal(matrix["dataframe_api"], True)
        assert_equal(matrix["direct_jvm_spark_context"], False)
        assert_equal(matrix["rdd_manipulation"], False)

    for name, fn in [
        ("1. connect session configuration", t1),
        ("2. logical plan serialization concept", t2),
        ("3. arrow roundtrip via toArrow()", t3),
        ("4. verify connect client module", t4),
        ("5. connect feature matrix", t5),
    ]:
        check(name, fn)

    spark.stop()


if __name__ == "__main__":
    main()
