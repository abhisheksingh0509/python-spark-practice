"""Day 14 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pyarrow.parquet as pq  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import exercises.day14_formats_pushdown as ex  # noqa: E402
from exercises.day14_formats_pushdown import ROW_GROUP_BYTES  # noqa: E402

COLS = ["customer_id", "event_type", "event_date"]


def write_unclustered(events, path):
    events.select(*COLS).repartition(8).write.mode("overwrite").parquet(path)


def write_clustered(events, path):
    # repartitionByRange puts disjoint customer_id ranges in different files; sortWithinPartitions
    # then makes each ROW GROUP inside a file cover a narrow range too. Now the min/max footer
    # statistics are selective and the reader can skip almost everything.
    (events.select(*COLS)
     .repartitionByRange(8, F.col("customer_id"))
     .sortWithinPartitions("customer_id")
     .write.mode("overwrite").parquet(path))


def row_groups_matching(path, col, value):
    hits = total = 0
    for f in sorted(Path(path).glob("*.parquet")):
        md = pq.ParquetFile(f).metadata
        for i in range(md.num_row_groups):
            rg = md.row_group(i)
            for j in range(rg.num_columns):
                c = rg.column(j)
                if c.path_in_schema != col:
                    continue
                total += 1
                st = c.statistics
                # No stats -> the reader cannot skip it, so it counts as a candidate.
                if st is None or not st.has_min_max or (st.min <= value <= st.max):
                    hits += 1
    return hits, total


def compare_codecs(events, base):
    sizes = {}
    for codec in ("snappy", "zstd"):
        p = f"{base}_{codec}"
        (events.select(*COLS).repartition(4)
         .write.mode("overwrite").option("compression", codec).parquet(p))
        sizes[codec] = sum(f.stat().st_size for f in Path(p).glob("*.parquet"))
    return sizes["snappy"], sizes["zstd"]


def evolved_read(spark, base):
    spark.createDataFrame([(1, "x"), (2, "y")], "id int, a string") \
         .write.mode("overwrite").parquet(base)
    spark.createDataFrame([(3, "z", 9.5)], "id int, a string, b double") \
         .write.mode("append").parquet(base)
    # mergeSchema unions the schemas across files. Cost: a footer read of EVERY file, which is
    # fine for hundreds and painful for a million -- Iceberg/Delta solve this with a metadata
    # layer and column IDs instead.
    return spark.read.option("mergeSchema", "true").parquet(base)


ex.write_unclustered = write_unclustered
ex.write_clustered = write_clustered
ex.row_groups_matching = row_groups_matching
ex.compare_codecs = compare_codecs
ex.evolved_read = evolved_read

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * This is the day's whole point: BOTH layouts show the same `PushedFilters` in the plan, but
    only the clustered one can actually skip anything. "PushedFilters is present" means the
    filter was OFFERED to the reader, not that data was skipped.
  * Physical layout is a write-time decision: sort / repartitionByRange / Z-order / liquid
    clustering on the columns people filter by. You cannot tune your way out of a bad layout.
  * Parquet layout to be able to recite: file -> row groups (~128 MB) -> column chunks ->
    pages (~1 MB), plus a footer with schema and per-row-group min/max/null-count stats.
  * zstd is the modern default: near-gzip ratio at near-snappy speed. Splittability is a
    property of the CONTAINER (Parquet is always splittable at row-group level); gzipped CSV
    is not splittable and that is a different, much worse problem.
  * Partition pruning skips directories at plan time and is a far bigger win than row-group
    skipping. Get the partition column right first, then cluster inside it.
""")
