"""Day 09 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

import exercises.day09_dataframe_api as ex  # noqa: E402

SUPPLIER_SCHEMA = (
    "supplier_id STRING, supplier_name STRING, city STRING, "
    "contract_start DATE, active BOOLEAN, credit_limit DOUBLE"
)


def typed_read(spark, path):
    # PERMISSIVE (the default) turns unparseable values into NULL instead of failing. Explicit
    # schema = no extra inference pass, and no "the type changed between Tuesday and Wednesday".
    return (spark.read
            .option("header", True)
            .option("mode", "PERMISSIVE")
            .schema(SUPPLIER_SCHEMA)
            .csv(path))


def null_safe_flags(orders):
    return orders.select(
        "order_id",
        F.col("customer_id").isNotNull().alias("has_customer"),
        # coalesce AFTER the comparison: (NULL > 500) is NULL, and NULL is neither true nor
        # false. Leaving it NULL makes .filter("is_big") and .filter("NOT is_big") both drop
        # the row -- rows that vanish from both sides of a partition is a classic audit failure.
        F.coalesce(F.col("amount") > 500, F.lit(False)).alias("is_big"),
        F.coalesce(F.col("amount"), F.lit(0.0)).alias("amount_or_zero"),
    )


def date_features(orders):
    return orders.select(
        "order_id",
        "order_date",
        F.trunc("order_date", "month").alias("month_start"),
        F.dayofweek("order_date").alias("day_of_week"),
        F.datediff("ingest_date", "order_date").alias("days_to_ingest"),
    )


def safe_union(a, b):
    # unionByName matches on NAME; allowMissingColumns fills the gaps with NULL.
    # Plain union() matches by POSITION and would have put 'Berlin' in customer_id.
    return a.unionByName(b, allowMissingColumns=True)


def surrogate_key(orders):
    # Deterministic: same business key -> same hash, every run, every cluster.
    # coalesce to a sentinel so NULL and '' cannot collide, and use a separator that cannot
    # occur in the data so ('ab','c') and ('a','bc') do not hash alike.
    key = F.concat_ws(
        "||",
        F.coalesce(F.col("order_id").cast("string"), F.lit("<null>")),
        F.coalesce(F.col("order_date").cast("string"), F.lit("<null>")),
    )
    return orders.select("order_id", "order_date", F.sha2(key, 256).alias("order_sk"))


def explode_tags(spark):
    df = spark.createDataFrame([(1, ["a", "b"]), (2, []), (3, None)], "id int, tags array<string>")
    # explode_outer keeps the row with a NULL tag. explode would silently drop ids 2 and 3 --
    # a row-count drop with no error, which is the worst kind.
    return df.select("id", F.explode_outer("tags").alias("tag"))


ex.typed_read = typed_read
ex.null_safe_flags = null_safe_flags
ex.date_features = date_features
ex.safe_union = safe_union
ex.surrogate_key = surrogate_key
ex.explode_tags = explode_tags

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  1. inferSchema costs an extra pass AND is non-deterministic across days. Declare the schema.
  2. Three-valued logic: NULL is not false. Decide explicitly what a NULL means for every
     boolean you derive, and make it non-NULL before it reaches a filter or a groupBy.
  4. unionByName(allowMissingColumns=True) is the only union you should write in production.
  5. sha2/xxhash64 of a normalised business key beats monotonically_increasing_id (unique but
     unstable) and row_number (needs a global sort). Stability is what makes reruns idempotent.
  6. explode vs explode_outer is a silent-data-loss decision, not a style choice.
""")
