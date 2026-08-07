"""Day 19 — Incremental ingestion, CDC, and upserts without a table format.

Run:  python exercises/day19_incremental_cdc.py

Everything here is what MERGE does under the hood. Doing it by hand once is the fastest way to
understand why Delta/Iceberg exist — and to be able to answer "how would you upsert into plain
Parquet?" without hand-waving.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import DATA_DIR, get_spark, load  # noqa: E402

SCRATCH = DATA_DIR / "_scratch" / "day19"

# A CDC batch: several events per key, ordered by lsn. op is I/U/D.
CDC_ROWS = [
    # (order_id, lsn, op, status,       amount)
    ("O1", 10, "I", "PENDING",   100.0),
    ("O1", 12, "U", "COMPLETED", 120.0),   # latest for O1
    ("O2", 11, "I", "PENDING",    50.0),
    ("O2", 15, "D", "PENDING",    50.0),   # O2 ends deleted
    ("O3", 14, "I", "PENDING",    75.0),   # new key
    ("O4",  9, "U", "COMPLETED",  10.0),   # STALE: target already has lsn 20
]
TARGET_ROWS = [
    # (order_id, lsn, status,      amount)
    ("O1",  8, "PENDING",    100.0),
    ("O2",  8, "PENDING",     50.0),
    ("O4", 20, "COMPLETED",  999.0),       # newer than the CDC row -> must NOT be overwritten
]


def watermark_filter(df: DataFrame, watermark: str, lap_hours: int) -> DataFrame:
    """Task 1. Incremental pull: keep rows whose `updated_at` is newer than
    (watermark - lap_hours).

    The safety lap is deliberate: source clocks skew and transactions commit out of order, so a
    strict `> watermark` loses rows forever. The overlap is harmless BECAUSE the downstream
    apply is idempotent — say those two sentences together in an interview.
    TODO
    """
    raise NotImplementedError


def reduce_cdc(cdc: DataFrame) -> DataFrame:
    """Task 2. Reduce a CDC batch to ONE row per order_id: the highest lsn.

    Return all original columns. This is what makes the merge O(changed keys) rather than
    O(events), and what makes re-applying the same batch a no-op.
    TODO
    """
    raise NotImplementedError


def apply_merge(target: DataFrame, staged: DataFrame) -> DataFrame:
    """Task 3. Apply a reduced CDC batch to `target`. Semantics:

        matched and staged.op = 'D'          -> delete the row
        matched and staged.lsn > target.lsn  -> update (status, amount, lsn)
        matched and staged.lsn <= target.lsn -> keep the target row unchanged (stale event)
        not matched and op <> 'D'            -> insert
        not matched and op = 'D'             -> nothing

    Return columns (order_id, lsn, status, amount) ordered however you like.
    TODO: an anti-join for the untouched rows, plus a union with the surviving staged rows.
    """
    raise NotImplementedError


def affected_partitions(batch: DataFrame, date_col: str) -> list[str]:
    """Task 4. Which date partitions does this batch touch? Return sorted 'YYYY-MM-DD' strings.

    TODO: this one query is what turns "recompute a rolling 7-day window" into "recompute the
    1.2 days that actually received data".
    """
    raise NotImplementedError


def idempotent_partition_write(spark: SparkSession, df: DataFrame, path: str) -> None:
    """Task 5. Write `df` partitioned by order_date so that ONLY the partitions present in the
    data are replaced, and running it twice leaves exactly the same table.

    TODO: dynamic partition overwrite. Know the failure mode you are accepting: a partial batch
    silently replaces a full partition with a subset, so real pipelines pair this with a
    row-count assertion before the write.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 19 — Incremental & CDC")
    spark = get_spark("day19", shuffle_partitions=8)
    orders = load(spark, "orders")
    if SCRATCH.exists():
        shutil.rmtree(SCRATCH)

    cdc = spark.createDataFrame(CDC_ROWS, "order_id string, lsn int, op string, status string, amount double")
    target = spark.createDataFrame(TARGET_ROWS, "order_id string, lsn int, status string, amount double")

    def t1():
        got = watermark_filter(orders, "2026-01-10 00:00:00", lap_hours=6)
        exp = orders.filter("updated_at > timestamp('2026-01-09 18:00:00')").count()
        assert_equal(got.count(), exp, "rows after the lapped watermark")
        assert_equal(got.count() < orders.count(), True, "must actually filter something")

    def t2():
        red = reduce_cdc(cdc)
        assert_equal(red.count(), 4, "one row per order_id")
        got = {r["order_id"]: (r["lsn"], r["op"]) for r in red.collect()}
        assert_equal(got, {"O1": (12, "U"), "O2": (15, "D"), "O3": (14, "I"), "O4": (9, "U")})

    def t3():
        out = apply_merge(target, reduce_cdc(cdc))
        assert_equal(sorted(out.columns), ["amount", "lsn", "order_id", "status"], "columns")
        got = {r["order_id"]: (r["lsn"], r["status"], r["amount"]) for r in out.collect()}
        assert_equal(got, {
            "O1": (12, "COMPLETED", 120.0),   # updated
            "O3": (14, "PENDING", 75.0),      # inserted
            "O4": (20, "COMPLETED", 999.0),   # stale event ignored -> target preserved
        }, "O2 must be gone (deleted)")

    def t4():
        batch = orders.filter("ingest_date = '2026-01-07'")
        got = affected_partitions(batch, "order_date")
        exp = sorted(str(r["order_date"]) for r in batch.select("order_date").distinct().collect())
        assert_equal(got, exp)
        assert_equal(len(got) > 1, True, "late arrivals mean one ingest day touches several event days")
        print(f"       ingest_date 2026-01-07 touches order_dates: {got}")

    def t5():
        path = str(SCRATCH / "target")
        seed = orders.filter("order_date <= '2026-01-03'").select("order_id", "order_date", "amount")
        seed.write.mode("overwrite").partitionBy("order_date").parquet(path)
        before = spark.read.parquet(path).count()

        batch = orders.filter("order_date = '2026-01-02'").select("order_id", "order_date", "amount")
        idempotent_partition_write(spark, batch, path)
        after_once = spark.read.parquet(path).count()
        idempotent_partition_write(spark, batch, path)          # rerun — must be a no-op
        after_twice = spark.read.parquet(path).count()

        assert_equal(after_once, before, "only the 2026-01-02 partition should be replaced, not the table")
        assert_equal(after_twice, after_once, "rerunning must not duplicate anything")
        assert_equal(spark.read.parquet(path).filter("order_date = '2026-01-01'").count() > 0, True,
                     "untouched partitions must survive")

    for name, fn in [("1. watermark with a safety lap", t1), ("2. reduce CDC to latest per key", t2),
                     ("3. apply merge (upsert + delete + stale guard)", t3),
                     ("4. affected partitions", t4), ("5. idempotent partition overwrite", t5)]:
        check(name, fn)

    print("\nRecall: qa/week4.md Day 19 — Q2, Q4, Q5, Q7")
    spark.stop()


if __name__ == "__main__":
    main()
