"""Day 09 — DataFrame API in anger: schemas, NULLs, dates, arrays, safe unions, keys.

Run:  python exercises/day09_dataframe_api.py

These are the operations you actually type all day. The traps here (NULL semantics, union by
position, non-deterministic ids) are the ones that produce silently wrong tables.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402


def typed_read(spark: SparkSession, path: str) -> DataFrame:
    """Task 1. Read data/raw/suppliers.csv with an EXPLICIT schema — never inferSchema.

    Target schema, in order:
        supplier_id STRING, supplier_name STRING, city STRING,
        contract_start DATE, active BOOLEAN, credit_limit DOUBLE
    Bad values must land as NULL rather than failing the read, and malformed rows must not
    abort the job. Header is present.
    TODO: pass a DDL schema string and think about which `mode` you want.
    """
    raise NotImplementedError


def null_safe_flags(orders: DataFrame) -> DataFrame:
    """Task 2. Add three boolean columns to `orders` and return
    (order_id, has_customer, is_big, amount_or_zero):

        has_customer    customer_id IS NOT NULL
        is_big          amount > 500, and FALSE (not NULL) when amount is NULL
        amount_or_zero  amount with NULL replaced by 0.0

    TODO: the trap is is_big — `col("amount") > 500` yields NULL for NULL amounts, and a NULL
    in a filter behaves as false while a NULL in a groupBy becomes its own group.
    """
    raise NotImplementedError


def date_features(orders: DataFrame) -> DataFrame:
    """Task 3. Return (order_id, order_date, month_start, day_of_week, days_to_ingest).

        month_start     first day of order_date's month, as DATE
        day_of_week     1..7 integer
        days_to_ingest  whole days between order_date and ingest_date (>= 0)
    TODO: use built-ins (trunc/date_trunc, dayofweek, datediff), not a UDF.
    """
    raise NotImplementedError


def safe_union(a: DataFrame, b: DataFrame) -> DataFrame:
    """Task 4. Union two frames whose columns are in a DIFFERENT ORDER and where `b` is
    missing one column entirely, without corrupting the data.

    TODO: one function call does this correctly. `union` matches by position and will happily
    put cities in the country column.
    """
    raise NotImplementedError


def surrogate_key(orders: DataFrame) -> DataFrame:
    """Task 5. Add a DETERMINISTIC surrogate key `order_sk` derived from
    (order_id, order_date) — same input must always produce the same key, across runs and
    across clusters.

    Return (order_id, order_date, order_sk).
    TODO: monotonically_increasing_id() is NOT deterministic. Hash the null-normalised business
    key with a separator that cannot appear in the data.
    """
    raise NotImplementedError


def explode_tags(spark: SparkSession) -> DataFrame:
    """Task 6. Given the frame below, return one row per (id, tag), KEEPING ids whose tag array
    is empty or null (they get tag = NULL).

        [(1, ["a","b"]), (2, []), (3, None)]
    Expected: (1,'a'), (1,'b'), (2,None), (3,None)   -- 4 rows.
    TODO: plain explode drops rows 2 and 3 silently. That silent drop is the bug.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 09 — DataFrame API")
    spark = get_spark("day09", shuffle_partitions=8)
    orders = load(spark, "orders")
    csv_path = str(Path(__file__).resolve().parents[1] / "data" / "raw" / "suppliers.csv")

    def t1():
        df = typed_read(spark, csv_path)
        types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
        assert_equal(types, {"supplier_id": "string", "supplier_name": "string", "city": "string",
                             "contract_start": "date", "active": "boolean", "credit_limit": "double"})
        assert_equal(df.filter("contract_start IS NULL").count() > 0, True,
                     "unparseable dates must become NULL, not blow up the read")

    def t2():
        df = null_safe_flags(orders)
        assert_equal(df.columns, ["order_id", "has_customer", "is_big", "amount_or_zero"], "columns")
        assert_equal(df.filter("is_big IS NULL").count(), 0, "is_big must never be NULL")
        assert_equal(df.filter("amount_or_zero IS NULL").count(), 0, "amount_or_zero must never be NULL")
        assert_equal(df.filter("has_customer = false").count(), orders.filter("customer_id IS NULL").count())
        assert_equal(df.filter("is_big").count(), orders.filter("amount > 500").count())

    def t3():
        df = date_features(orders)
        assert_equal(df.columns, ["order_id", "order_date", "month_start", "day_of_week", "days_to_ingest"])
        r = df.filter("days_to_ingest > 0").first()
        assert_equal(r is not None, True, "some orders arrive late — those must show days_to_ingest > 0")
        assert_equal(df.filter("days_to_ingest < 0").count(), 0, "ingest cannot precede the order")
        assert_equal(df.filter("month_start > order_date").count(), 0)

    def t4():
        a = spark.createDataFrame([("C1", "Stockholm", "SE")], "customer_id string, city string, country string")
        b = spark.createDataFrame([("Berlin", "C2")], "city string, customer_id string")  # reordered, no country
        out = safe_union(a, b).orderBy("customer_id")
        assert_equal([tuple(r) for r in out.select("customer_id", "city", "country").collect()],
                     [("C1", "Stockholm", "SE"), ("C2", "Berlin", None)])

    def t5():
        df = surrogate_key(orders).select("order_id", "order_date", "order_sk")
        again = surrogate_key(orders).select("order_id", "order_sk")
        j = df.join(again.withColumnRenamed("order_sk", "sk2"), "order_id")
        assert_equal(j.filter("order_sk <> sk2").count(), 0, "key must be stable across recomputation")
        distinct_keys = df.select("order_sk").distinct().count()
        distinct_ids = df.select("order_id", "order_date").distinct().count()
        assert_equal(distinct_keys, distinct_ids, "one key per distinct business key (no collisions)")

    def t6():
        out = explode_tags(spark).orderBy("id", "tag")
        assert_equal([tuple(r) for r in out.collect()], [(1, "a"), (1, "b"), (2, None), (3, None)])

    for name, fn in [("1. explicit schema read", t1), ("2. null-safe flags", t2),
                     ("3. date features", t3), ("4. safe union", t4),
                     ("5. deterministic surrogate key", t5), ("6. explode without losing rows", t6)]:
        check(name, fn)

    print("\nRecall: qa/week2.md Day 9 — Q1, Q3, Q7, Q8")
    spark.stop()


if __name__ == "__main__":
    main()
