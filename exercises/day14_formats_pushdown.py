"""Day 14 — Parquet internals, predicate pushdown, partition pruning, data skipping.

Run:  python exercises/day14_formats_pushdown.py

Today you prove a claim most engineers only repeat: *pushdown only helps if the data is
physically clustered on the filter column*. You will read real Parquet footers with pyarrow
and count how many row groups a query can actually skip.

Writes into data/_scratch/. Safe to delete.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pyarrow.parquet as pq  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import DATA_DIR, executed_plan, get_spark, load  # noqa: E402

SCRATCH = DATA_DIR / "_scratch" / "day14"
# Row-group size is a HADOOP property, not a DataFrameWriter option — setting it as
# .option("parquet.block.size", ...) silently does nothing. main() passes it as
# spark.hadoop.parquet.block.size so each file ends up with many small row groups to skip.
ROW_GROUP_BYTES = 1 << 16   # 64 KB


def write_unclustered(events: DataFrame, path: str) -> None:
    """Task 1a. Write `events` (columns customer_id, event_type, event_date only) as 8 Parquet
    files with NO ordering.

    TODO: just repartition(8) and write — the row-group size is already configured on the
    session.
    """
    raise NotImplementedError


def write_clustered(events: DataFrame, path: str) -> None:
    """Task 1b. Write the SAME columns and the same file count — but physically clustered by
    customer_id so each row group covers a narrow customer_id range.

    TODO: repartitionByRange + sortWithinPartitions. This is the poor-man's Z-order, and the
    whole reason `OPTIMIZE ... ZORDER BY` exists.
    """
    raise NotImplementedError


def row_groups_matching(path: str, col: str, value: str) -> tuple[int, int]:
    """Task 2. Read the Parquet footers under `path` and return
    (row_groups_that_could_contain_value, total_row_groups).

    A row group can be skipped when the value falls outside its [min, max] for that column.
    TODO: pq.ParquetFile(f).metadata -> .row_group(i) -> .column(j) -> .statistics
    (match on statistics.path_in_schema == col; skip row groups with no statistics).
    """
    raise NotImplementedError


def compare_codecs(events: DataFrame, base: str) -> tuple[int, int]:
    """Task 3. Write the same 3 columns twice — once with snappy, once with zstd — and return
    (snappy_bytes, zstd_bytes). Use 4 files each.

    TODO: .option("compression", ...). Both are splittable inside Parquet; the codec only
    changes page compression, never splittability.
    """
    raise NotImplementedError


def evolved_read(spark: SparkSession, base: str) -> DataFrame:
    """Task 4. Two write batches land in the same folder: batch 1 has (id, a) and batch 2 has
    (id, a, b). Read the folder so BOTH columns are visible, with NULL b for batch-1 rows.

    Write both batches yourself under `base`, then read. Return the DataFrame.
    TODO: the reader option is the point of the task — and know its cost: it reads the footer
    of every file to reconcile schemas.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 14 — Formats, pushdown, data skipping")
    spark = get_spark("day14", shuffle_partitions=8,
                      extra_conf={"spark.hadoop.parquet.block.size": str(ROW_GROUP_BYTES)})
    events = load(spark, "events")
    orders = load(spark, "orders")
    if SCRATCH.exists():
        shutil.rmtree(SCRATCH)
    SCRATCH.mkdir(parents=True, exist_ok=True)

    unclustered, clustered = str(SCRATCH / "unclustered"), str(SCRATCH / "clustered")

    def t1():
        write_unclustered(events, unclustered)
        write_clustered(events, clustered)
        for p in (unclustered, clustered):
            files = [f for f in Path(p).glob("*.parquet")]
            assert_equal(len(files), 8, f"8 files expected in {Path(p).name}")
            assert_equal(spark.read.parquet(p).count(), events.count(), "no rows lost")
            assert_equal(sorted(spark.read.parquet(p).columns),
                         ["customer_id", "event_date", "event_type"], "columns")

    def t2():
        target = "C0004242"
        hit_u, total_u = row_groups_matching(unclustered, "customer_id", target)
        hit_c, total_c = row_groups_matching(clustered, "customer_id", target)
        assert_equal(total_u > 8, True, f"expected several row groups per file, got {total_u} total")
        assert_equal(hit_u / total_u > 0.8, True,
                     f"unclustered: nearly every row group must be a candidate, got {hit_u}/{total_u}")
        assert_equal(hit_c / total_c < 0.2, True,
                     f"clustered: most row groups must be skippable, got {hit_c}/{total_c}")
        print(f"       candidate row groups: unclustered {hit_u}/{total_u}, clustered {hit_c}/{total_c}")

    def t3():
        snappy, zstd = compare_codecs(events, str(SCRATCH / "codec"))
        assert_equal(zstd < snappy, True, f"zstd {zstd} should beat snappy {snappy}")
        print(f"       snappy {snappy/1e6:.2f} MB vs zstd {zstd/1e6:.2f} MB "
              f"({100 * (1 - zstd/snappy):.0f}% smaller)")

    def t4():
        df = evolved_read(spark, str(SCRATCH / "eshape"))
        assert_equal(sorted(df.columns), ["a", "b", "id"], "both batches' columns visible")
        assert_equal(df.filter("b IS NULL").count() > 0, True, "old rows read b as NULL")
        assert_equal(df.filter("b IS NOT NULL").count() > 0, True, "new rows have b")

    def section(plan: str, field: str) -> str:
        """Extract just the bracketed list after `field:` — naive slicing runs straight into
        the next field and gives false positives."""
        if f"{field}: [" not in plan:
            return ""
        after = plan.split(f"{field}: [", 1)[1]
        return after.split("]", 1)[0]

    def t5():
        # partition pruning (directories, plan time) vs predicate pushdown (row groups, read time)
        p1 = executed_plan(orders.filter("order_date = '2026-01-05'"))
        p2 = executed_plan(orders.filter("amount > 700"))
        assert_equal("order_date" in section(p1, "PartitionFilters"), True,
                     "order_date must appear under PartitionFilters")
        assert_equal("amount" in section(p2, "PushedFilters"), True,
                     "amount must appear under PushedFilters")
        assert_equal("amount" in section(p2, "PartitionFilters"), False,
                     "amount is NOT a partition column — it cannot prune directories")

    for name, fn in [("1. write unclustered + clustered", t1),
                     ("2. row groups skippable (the real pushdown test)", t2),
                     ("3. snappy vs zstd", t3), ("4. schema evolution on read", t4),
                     ("5. pruning vs pushdown in the plan", t5)]:
        check(name, fn)

    print("\nRecall: qa/week3.md Day 14 — Q1, Q2, Q3, Q6")
    spark.stop()


if __name__ == "__main__":
    main()
