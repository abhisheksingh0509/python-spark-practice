"""Day 21 — Idempotency, deduplication, restartability.

Run:  python exercises/day21_idempotency.py

The single most valuable property a batch job can have: running it twice leaves the same state
as running it once. Retries are guaranteed — by the task scheduler, by Airflow, by a human at
3 a.m. Everything today is about making the second run harmless.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import DATA_DIR, get_spark, load  # noqa: E402

SCRATCH = DATA_DIR / "_scratch" / "day21"


def dedupe_latest(df: DataFrame, key: str, order_cols: list[str]) -> DataFrame:
    """Task 1. Keep one row per `key`, the greatest by `order_cols` (all DESC), DETERMINISTICALLY.

    Return all original columns.
    TODO: row_number over a window. The tiebreaker chain is the whole point — with only
    `updated_at` and a real tie, the winner varies between runs and the job stops being
    idempotent. dropDuplicates([key]) keeps an ARBITRARY row and is not an alternative.
    """
    raise NotImplementedError


def duplicate_report(df: DataFrame, key: str, by: str) -> DataFrame:
    """Task 2. The production monitor: per `by` value, return
    (by, rows, distinct_keys, dupes) where dupes = rows - distinct_keys.

    Return only the groups with dupes > 0, ordered by dupes descending.
    TODO: cheap, per-partition, and it pinpoints the bad batch instead of just saying
    "there are duplicates somewhere".
    """
    raise NotImplementedError


def write_idempotent(spark: SparkSession, df: DataFrame, path: str) -> None:
    """Task 3. Write one day's slice so that running it twice produces an identical table.

    `df` is already filtered to a single order_date. Partition by order_date.
    TODO
    """
    raise NotImplementedError


def write_append(df: DataFrame, path: str) -> None:
    """Task 4. The counter-example: a plain append. You will PROVE it is not idempotent.

    TODO: one line. The point is to see the duplicate count double.
    """
    raise NotImplementedError


def restartable_units(df: DataFrame, date_col: str) -> list[str]:
    """Task 5. Return the sorted list of independently-recomputable work units (dates).

    TODO: this is what makes a failed run resumable — each unit is computed and written
    independently, so a failure at 60% means rerunning the remaining units, not the whole job.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 21 — Idempotency & dedup")
    spark = get_spark("day21", shuffle_partitions=8)
    orders = load(spark, "orders")
    if SCRATCH.exists():
        shutil.rmtree(SCRATCH)

    def t1():
        out = dedupe_latest(orders, "order_id", ["updated_at", "status"])
        assert_equal(out.count(), orders.select("order_id").distinct().count(), "one row per order_id")
        # determinism: recomputing must select exactly the same rows
        again = dedupe_latest(orders, "order_id", ["updated_at", "status"])
        a = out.select("order_id", "amount", "status").withColumnRenamed("amount", "a1")
        b = again.select("order_id", "amount", "status").withColumnRenamed("amount", "a2")
        diff = a.join(b, ["order_id", "status"]).filter("a1 <> a2 OR (a1 IS NULL) <> (a2 IS NULL)").count()
        assert_equal(diff, 0, "the same input must select the same winners")
        dropped = orders.count() - out.count()
        assert_equal(dropped > 0, True, "the dataset really does contain duplicate order_ids")
        print(f"       removed {dropped:,} duplicate rows ({100 * dropped / orders.count():.1f}%)")

    def t2():
        rep = duplicate_report(orders, "order_id", "order_date")
        assert_equal(rep.columns, ["order_date", "rows", "distinct_keys", "dupes"], "columns")
        assert_equal(rep.count() > 0, True, "duplicates exist and must be reported")
        assert_equal(rep.filter("dupes <= 0").count(), 0, "only report groups that actually have dupes")
        total = rep.agg(F.sum("dupes")).first()[0]
        assert_equal(total, orders.count() - orders.select("order_id").distinct().count(),
                     "reported dupes must reconcile with the global figure")

    def t3():
        path = str(SCRATCH / "idem")
        day = orders.filter("order_date = '2026-01-02'").select("order_id", "order_date", "amount")
        write_idempotent(spark, day, path)
        once = spark.read.parquet(path).count()
        write_idempotent(spark, day, path)
        twice = spark.read.parquet(path).count()
        assert_equal(twice, once, "a second identical run must change nothing")

    def t4():
        path = str(SCRATCH / "append")
        day = orders.filter("order_date = '2026-01-02'").select("order_id", "order_date", "amount")
        write_append(day, path)
        once = spark.read.parquet(path).count()
        write_append(day, path)
        twice = spark.read.parquet(path).count()
        assert_equal(twice, 2 * once, "append is NOT idempotent — the rerun must duplicate everything")
        print(f"       append rerun: {once:,} rows -> {twice:,} rows. This is the failure mode.")

    def t5():
        units = restartable_units(orders, "order_date")
        exp = sorted(str(r["order_date"]) for r in orders.select("order_date").distinct().collect())
        assert_equal(units, exp)
        assert_equal(len(units), 14, "14 independently recomputable day-partitions")

    for name, fn in [("1. deterministic dedup", t1), ("2. duplicate monitor", t2),
                     ("3. idempotent write", t3), ("4. append is not idempotent", t4),
                     ("5. restartable work units", t5)]:
        check(name, fn)

    print("\nRecall: qa/week4.md Day 21 — Q1, Q2, Q3, Q5")
    spark.stop()


if __name__ == "__main__":
    main()
