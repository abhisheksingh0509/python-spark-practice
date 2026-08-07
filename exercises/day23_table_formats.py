"""Day 23 — Table formats: build a miniature one, so you know what Delta/Iceberg buy you.

Run:  python exercises/day23_table_formats.py

No delta-spark or iceberg jars needed. You will implement, by hand, the four things a table
format gives you on top of a folder of Parquet:

    atomic commit · snapshot isolation · time travel · vacuum

Doing it yourself for 40 lines is the fastest route to answering "why not just use Parquet
directories?" with something better than "because ACID".

Layout you will build under data/_scratch/day23/mini_table/:
    v1/ v2/ v3/ ...      immutable data versions (Parquet)
    _manifest.json       {"current": 3, "versions": {"1": {...}, ...}}   <- the commit log
"""

from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import DATA_DIR, get_spark, load  # noqa: E402

TABLE = DATA_DIR / "_scratch" / "day23" / "mini_table"
MANIFEST = TABLE / "_manifest.json"


def commit(spark: SparkSession, df: DataFrame, table_dir: Path) -> int:
    """Task 1. Write `df` as a NEW version and atomically make it current. Return the version.

    Steps:
      1. read the manifest (or start at version 0 if absent)
      2. write the data to table_dir/v{n+1}/ — a fresh directory, never touching older ones
      3. write the manifest LAST, with current = n+1 and a row_count recorded per version

    The ordering is the whole trick: data first, pointer last. A crash before the manifest write
    leaves orphaned files that no reader can see — never a half-visible table.
    TODO
    """
    raise NotImplementedError


def read_table(spark: SparkSession, table_dir: Path, version: int | None = None) -> DataFrame:
    """Task 2. Read the current version, or a specific one when `version` is given (time travel).

    TODO: readers consult the manifest, never `ls` the directory. That is exactly why Delta and
    Iceberg are fast to plan on object storage — no LIST call to enumerate the table.
    """
    raise NotImplementedError


def history(table_dir: Path) -> list[dict]:
    """Task 3. Return [{"version": int, "row_count": int}, ...] ordered by version.

    TODO: this is `DESCRIBE HISTORY` in miniature.
    """
    raise NotImplementedError


def vacuum(table_dir: Path, keep_last: int) -> list[int]:
    """Task 4. Delete all but the newest `keep_last` versions. Return the deleted versions,
    sorted, and update the manifest so they are no longer listed.

    TODO: this is what actually reclaims storage — and it is what DESTROYS time travel beyond
    the retention window. Never vacuum below the retention any live reader depends on.
    """
    raise NotImplementedError


def restore(spark: SparkSession, table_dir: Path, version: int) -> int:
    """Task 5. Roll back: make the data of `version` current again by committing it as a NEW
    version. Return the new version number.

    TODO: rolling FORWARD to old data (rather than deleting versions) keeps the history honest
    and auditable — the same thing Delta's RESTORE does.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 23 — A miniature table format")
    spark = get_spark("day23", shuffle_partitions=4)
    orders = load(spark, "orders").select("order_id", "order_date", "status", "amount")
    if TABLE.parent.exists():
        shutil.rmtree(TABLE.parent)

    d1 = orders.filter("order_date = '2026-01-01'")
    d2 = orders.filter("order_date <= '2026-01-02'")
    d3 = orders.filter("order_date <= '2026-01-03'")
    state = {}

    def t1():
        v1 = commit(spark, d1, TABLE)
        v2 = commit(spark, d2, TABLE)
        v3 = commit(spark, d3, TABLE)
        state.update(v1=v1, v2=v2, v3=v3, n1=d1.count(), n2=d2.count(), n3=d3.count())
        assert_equal((v1, v2, v3), (1, 2, 3), "versions increment")
        assert_equal(MANIFEST.exists(), True, "manifest written")
        assert_equal(json.loads(MANIFEST.read_text())["current"], 3, "manifest points at the newest")

    def t2():
        assert_equal(read_table(spark, TABLE).count(), state["n3"], "current version")
        assert_equal(read_table(spark, TABLE, version=1).count(), state["n1"], "time travel to v1")
        assert_equal(read_table(spark, TABLE, version=2).count(), state["n2"], "time travel to v2")

    def t3():
        h = history(TABLE)
        assert_equal([e["version"] for e in h], [1, 2, 3], "history is ordered")
        assert_equal([e["row_count"] for e in h], [state["n1"], state["n2"], state["n3"]], "row counts")

    def t4():
        deleted = vacuum(TABLE, keep_last=2)
        assert_equal(deleted, [1], "only v1 is old enough to drop")
        assert_equal((TABLE / "v1").exists(), False, "v1 files physically gone")
        assert_equal([e["version"] for e in history(TABLE)], [2, 3], "history no longer lists v1")
        assert_equal(read_table(spark, TABLE).count(), state["n3"], "current version still readable")
        try:
            read_table(spark, TABLE, version=1)
        except Exception:
            pass          # expected: time travel beyond retention is gone
        else:
            raise AssertionError("reading a vacuumed version must fail loudly, not return stale data")

    def t5():
        new_v = restore(spark, TABLE, version=2)
        assert_equal(new_v, 4, "restore commits a NEW version rather than rewriting history")
        assert_equal(read_table(spark, TABLE).count(), state["n2"], "current data is v2's data")
        assert_equal([e["version"] for e in history(TABLE)], [2, 3, 4], "v3 is still in the history")

    for name, fn in [("1. atomic commit", t1), ("2. read + time travel", t2),
                     ("3. history", t3), ("4. vacuum destroys time travel", t4),
                     ("5. restore rolls forward", t5)]:
        check(name, fn)

    print("""
Now map each piece onto the real thing:
  _manifest.json          -> Delta's _delta_log/*.json + checkpoints, Iceberg's metadata/manifest tree
  write data, then pointer-> optimistic concurrency: writers race for the next version number
  read_table(version=)    -> VERSION AS OF / snapshot id
  history()               -> DESCRIBE HISTORY / .snapshots
  vacuum()                -> VACUUM / expire_snapshots (and the retention trap)
  restore()               -> RESTORE TABLE

What your 40 lines still do NOT have: row-level MERGE/DELETE, per-file min/max statistics for
data skipping, schema evolution with column IDs, partition evolution, concurrent-writer
conflict detection, and compaction. That list IS the answer to "why not just use Parquet?".""")
    print("\nRecall: qa/week4.md Day 23 — Q1, Q2, Q3, Q5")
    spark.stop()


if __name__ == "__main__":
    main()
