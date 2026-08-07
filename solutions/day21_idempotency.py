"""Day 21 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window, functions as F  # noqa: E402

import exercises.day21_idempotency as ex  # noqa: E402


def dedupe_latest(df, key, order_cols):
    # The TIEBREAKER CHAIN is what makes this idempotent. With only `updated_at`, two rows that
    # tie produce a winner chosen by whichever task happened to see them first -- so the output
    # changes between runs, downstream diffs flap, and nobody can reproduce yesterday's numbers.
    w = Window.partitionBy(key).orderBy(*[F.col(c).desc() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def duplicate_report(df, key, by):
    return (df.groupBy(by)
            .agg(F.count(F.lit(1)).alias("rows"),
                 F.countDistinct(key).alias("distinct_keys"))
            .withColumn("dupes", F.col("rows") - F.col("distinct_keys"))
            .filter("dupes > 0")
            .orderBy(F.col("dupes").desc()))


def write_idempotent(spark, df, path):
    # Dynamic overwrite replaces exactly the partitions the data covers. The second run writes
    # the same partition with the same content -> same final state. Idempotent by construction.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    df.write.mode("overwrite").partitionBy("order_date").parquet(path)


def write_append(df, path):
    df.write.mode("append").parquet(path)      # the counter-example


def restartable_units(df, date_col):
    return sorted(str(r[date_col]) for r in df.select(date_col).distinct().collect())


ex.dedupe_latest = dedupe_latest
ex.duplicate_report = duplicate_report
ex.write_idempotent = write_idempotent
ex.write_append = write_append
ex.restartable_units = restartable_units

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  1. dropDuplicates([key]) keeps an ARBITRARY row and is a full shuffle anyway -- all the cost
     of the window with none of the control. Use it only for byte-identical rows.
  2. count(*) vs count(distinct key) per partition is the cheapest duplicate monitor there is.
     Run it after every load and alert on any gap; log the top offending keys so triage starts
     with evidence.
  3/4. This pair is the day's lesson: overwrite-by-partition is idempotent by construction,
     append is not. If you must append, you need a transactional dedup key (Delta's
     txnAppId/txnVersion) or a dedup-on-read.
  5. Partition the work by a natural unit and make each independently computable AND writable.
     That is what turns "the job failed at 60%, rerun everything" into "rerun 4 units".

  The interview sentence: "exactly-once processing is not achievable end to end; exactly-once
  EFFECT is -- at-least-once delivery plus an idempotent, keyed, atomic apply."
""")
