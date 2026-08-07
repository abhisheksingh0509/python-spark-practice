"""Shared Spark helpers used by every exercise.

Import this instead of building your own SparkSession so that every day's
practice runs with the same, deliberately *small* defaults. Small defaults
matter: with 200 shuffle partitions on a laptop you cannot see skew, spills or
small-file problems. With 8 you can.
"""

from __future__ import annotations

import os
import sys
import time
from contextlib import contextmanager
from pathlib import Path

# Point Spark's Python workers at the SAME interpreter running the driver. Without this,
# executors spawn whatever `python3` is first on PATH (here: 3.14) and every job touching a
# Python worker dies with PYTHON_VERSION_MISMATCH. Must be set before the JVM starts.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = REPO_ROOT / "data"
WAREHOUSE_DIR = DATA_DIR / "warehouse"


def get_spark(
    app_name: str = "practice",
    shuffle_partitions: int = 8,
    aqe: bool = True,
    broadcast_threshold: str = "10MB",
    extra_conf: dict[str, str] | None = None,
) -> SparkSession:
    """Return a local SparkSession tuned for laptop-scale experiments.

    Args:
        shuffle_partitions: keep this small (4-16) so you can actually read the
            Spark UI. Set it to 1 to force skew to be obvious.
        aqe: turn OFF when you want to observe the *pre-AQE* physical plan, e.g.
            when practising manual skew salting or manual broadcast hints.
        broadcast_threshold: set to "-1" to disable broadcast joins entirely and
            force a sort-merge join.
    """
    WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)

    # Route the driver JVM at our quiet log4j2 config. In local mode the JVM is launched by
    # spark-submit when the first session is built, so setting it here does take effect.
    log4j_conf = REPO_ROOT / "conf" / "log4j2.properties"
    java_opts = f"-Dlog4j.configurationFile=file:{log4j_conf}" if log4j_conf.exists() else ""

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", str(aqe).lower())
        .config("spark.sql.adaptive.coalescePartitions.enabled", str(aqe).lower())
        .config("spark.sql.adaptive.skewJoin.enabled", str(aqe).lower())
        .config("spark.sql.autoBroadcastJoinThreshold", broadcast_threshold)
        .config("spark.sql.warehouse.dir", str(WAREHOUSE_DIR))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEM", "4g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.extraJavaOptions", java_opts)
        .config("spark.executor.extraJavaOptions", java_opts)
        # Show the short Python-side error, not a page of Scala frames.
        .config("spark.sql.pyspark.jvmStacktrace.enabled", "false")
    )

    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


def path(*parts: str) -> str:
    """Absolute path inside data/ — use for every read/write in the exercises."""
    return str(DATA_DIR.joinpath(*parts))


TABLES = ("customers", "products", "orders", "order_items", "events")


def load(spark: SparkSession, table: str) -> DataFrame:
    """Read one practice table from data/."""
    return spark.read.parquet(path(table))


def register_views(spark: SparkSession, tables: tuple[str, ...] = TABLES) -> dict[str, DataFrame]:
    """Load every practice table and register it as a temp view of the same name.

    Returns the dict of DataFrames too, so SQL days and DataFrame days share one setup line.
    """
    frames = {}
    for t in tables:
        df = load(spark, t)
        df.createOrReplaceTempView(t)
        frames[t] = df
    return frames


@contextmanager
def timed(label: str):
    """Wall-clock timer. Wrap an ACTION (count/write/collect), never a transform."""
    start = time.perf_counter()
    try:
        yield
    finally:
        print(f"[timing] {label}: {time.perf_counter() - start:.2f}s")


def explain(df: DataFrame, mode: str = "formatted") -> None:
    """Print the physical plan. Modes: simple | extended | codegen | cost | formatted."""
    df.explain(mode=mode)


def executed_plan(df: DataFrame) -> str:
    """The physical plan as text — the thing you actually read when tuning."""
    return df._jdf.queryExecution().executedPlan().toString()


def count_operator(df: DataFrame, operator: str) -> int:
    """How many times an operator appears in the physical plan.

    `count_operator(df, "Exchange")` is the fastest way to answer "how many shuffles is this?"
    """
    return executed_plan(df).count(operator)


def partition_sizes(df: DataFrame) -> list[int]:
    """Rows per Spark partition — the fastest way to see skew with your own eyes."""
    return df.rdd.glom().map(len).collect()


def show_skew(df: DataFrame, col: str, top: int = 10) -> None:
    """Print the heaviest key values for `col` — your first move on a slow join."""
    print(f"--- top {top} values of {col} ---")
    df.groupBy(col).count().orderBy("count", ascending=False).show(top, truncate=False)


def pause(message: str = "Spark UI is at http://localhost:4040 — press Enter to exit") -> None:
    """Keep the JVM alive so you can inspect the Spark UI before the app exits."""
    input(message)
