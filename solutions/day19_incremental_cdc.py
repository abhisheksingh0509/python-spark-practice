"""Day 19 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window, functions as F  # noqa: E402

import exercises.day19_incremental_cdc as ex  # noqa: E402


def watermark_filter(df, watermark, lap_hours):
    lo = F.expr(f"timestamp('{watermark}') - INTERVAL {lap_hours} HOURS")
    return df.filter(F.col("updated_at") > lo)


def reduce_cdc(cdc):
    # Rank by lsn: the single highest-lsn event already encodes the net effect for that key,
    # INCLUDING "the final state is deleted". Reducing first is what makes the apply idempotent.
    w = Window.partitionBy("order_id").orderBy(F.col("lsn").desc())
    return cdc.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def apply_merge(target, staged):
    cols = ["order_id", "lsn", "status", "amount"]

    # Rows the batch does not mention at all -> untouched.
    untouched = target.join(staged.select("order_id"), "order_id", "left_anti").select(*cols)

    # Matched rows: the staged event wins only if it is strictly newer. The `>` guard is what
    # makes re-applying an old batch a no-op instead of a regression.
    matched = (target.alias("t").join(staged.alias("s"), "order_id")
               .select(
                   F.col("order_id"),
                   F.when(F.col("s.lsn") > F.col("t.lsn"), F.col("s.lsn")).otherwise(F.col("t.lsn")).alias("lsn"),
                   F.when(F.col("s.lsn") > F.col("t.lsn"), F.col("s.status")).otherwise(F.col("t.status")).alias("status"),
                   F.when(F.col("s.lsn") > F.col("t.lsn"), F.col("s.amount")).otherwise(F.col("t.amount")).alias("amount"),
                   F.when(F.col("s.lsn") > F.col("t.lsn"), F.col("s.op")).otherwise(F.lit("KEEP")).alias("_op"),
               )
               .filter("_op <> 'D'")            # a winning delete removes the row
               .select(*cols))

    # New keys, unless the batch's final word on them is a delete.
    inserted = (staged.join(target.select("order_id"), "order_id", "left_anti")
                .filter("op <> 'D'").select(*cols))

    return untouched.unionByName(matched).unionByName(inserted)


def affected_partitions(batch, date_col):
    return sorted(str(r[date_col]) for r in batch.select(date_col).distinct().collect())


def idempotent_partition_write(spark, df, path):
    # dynamic mode replaces ONLY the partitions present in the data being written; static mode
    # (the default) would wipe the entire table.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    df.write.mode("overwrite").partitionBy("order_date").parquet(path)


ex.watermark_filter = watermark_filter
ex.reduce_cdc = reduce_cdc
ex.apply_merge = apply_merge
ex.affected_partitions = affected_partitions
ex.idempotent_partition_write = idempotent_partition_write

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  1. The safety lap and the idempotent apply are ONE design, not two. The lap re-reads a little,
     the idempotent merge absorbs it. Neither works alone.
  2. Reduce the CDC batch to one row per key BEFORE merging. Delta's MERGE will actually throw
     if the source has duplicate merge keys -- and rightly so, the result would be arbitrary.
  3. The `staged.lsn > target.lsn` guard is the whole of idempotency: replaying an old batch
     changes nothing. Without it, a retry silently regresses rows to older values.
  4. One ingest day touches several event days because of late arrivals. Computing the affected
     partitions is how you avoid recomputing a 7-day window every night.
  5. Dynamic partition overwrite is the poor-man's atomic upsert. It is NOT atomic (a reader can
     see a partition mid-swap) and a short batch silently truncates a partition -- which is
     exactly the pair of problems Delta/Iceberg were built to solve. Pair it with a row-count
     assertion before the write.
""")
