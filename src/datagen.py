"""Generates the retail dataset that all 30 days of practice run against.

Run once:      python -m src.datagen
Bigger data:   python -m src.datagen --scale 5

The data is deliberately dirty. Every defect below is the subject of at least
one exercise, so do not "fix" the generator:

  * skew            ~40% of events belong to one guest customer C0000001
  * duplicates      ~2% of orders appear twice with the same order_id
  * nulls           some orders have NULL amount / NULL customer_id
  * late arrivals   some orders land with ingest_date > order_date + 2
  * orphans         some order_items point at order_ids that do not exist
  * small files     events/ is written as many tiny files on purpose
  * schema drift    the last events snapshot has an extra column
  * messy text      raw CSV has quoted delimiters, bad dates, blank lines
  * malformed JSON  raw JSON has a few unparseable lines
"""

from __future__ import annotations

import argparse
import json
import random
import shutil
from pathlib import Path

from pyspark.sql import functions as F

from src.spark_utils import DATA_DIR, get_spark

SNAPSHOT_DATES = ["2026-01-01", "2026-01-02", "2026-01-03"]
START_DATE = "2026-01-01"
N_DAYS = 14


def _customers(spark, n: int):
    """Customer dimension with 3 daily snapshots — the input for SCD2 practice."""
    base = (
        spark.range(1, n + 1)
        .withColumn("customer_id", F.concat(F.lit("C"), F.lpad(F.col("id").cast("string"), 7, "0")))
        .withColumn("name", F.concat(F.lit("customer_"), F.col("id")))
        .withColumn("email", F.concat(F.lit("user"), F.col("id"), F.lit("@example.com")))
        .withColumn(
            "city",
            F.element_at(
                F.array(*[F.lit(c) for c in ["Stockholm", "Bangalore", "Berlin", "London", "Austin"]]),
                (F.pmod(F.col("id"), F.lit(5)) + 1).cast("int"),
            ),
        )
        .withColumn(
            "segment",
            F.when(F.col("id") % 10 == 0, "PLATINUM").when(F.col("id") % 3 == 0, "GOLD").otherwise("STANDARD"),
        )
        .withColumn("signup_date", F.expr(f"date_sub(to_date('{START_DATE}'), cast(rand(7) * 900 as int))"))
        .drop("id")
    )

    frames = []
    for i, snap in enumerate(SNAPSHOT_DATES):
        df = base.withColumn("snapshot_date", F.to_date(F.lit(snap)))
        if i >= 1:
            # ~5% of customers move city on each later snapshot -> SCD2 change rows.
            df = df.withColumn(
                "city",
                F.when(F.pmod(F.crc32(F.col("customer_id")), F.lit(100)) < 5 * i, F.lit("Zurich")).otherwise(F.col("city")),
            )
        if i == 2:
            # a handful of upgrades -> a second tracked attribute change
            df = df.withColumn(
                "segment",
                F.when(F.pmod(F.crc32(F.col("email")), F.lit(100)) < 3, F.lit("GOLD")).otherwise(F.col("segment")),
            )
        frames.append(df)

    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out


def _products(spark, n: int):
    """Small dimension — small enough to broadcast. Check with .explain()."""
    return (
        spark.range(1, n + 1)
        .withColumn("product_id", F.concat(F.lit("P"), F.lpad(F.col("id").cast("string"), 6, "0")))
        .withColumn(
            "category",
            F.element_at(
                F.array(*[F.lit(c) for c in ["electronics", "grocery", "apparel", "home", "toys", "beauty"]]),
                (F.pmod(F.col("id"), F.lit(6)) + 1).cast("int"),
            ),
        )
        .withColumn("product_name", F.concat(F.col("category"), F.lit("_item_"), F.col("id")))
        .withColumn("unit_price", F.round(F.rand(11) * 490 + 10, 2))
        .withColumn("supplier_id", F.concat(F.lit("S"), F.lpad((F.pmod(F.col("id"), F.lit(50)) + 1).cast("string"), 4, "0")))
        .drop("id")
    )


def _orders(spark, n: int, n_customers: int):
    orders = (
        spark.range(1, n + 1)
        .withColumn("order_id", F.concat(F.lit("O"), F.lpad(F.col("id").cast("string"), 10, "0")))
        .withColumn("day_offset", (F.rand(3) * N_DAYS).cast("int"))
        .withColumn("order_date", F.expr(f"date_add(to_date('{START_DATE}'), day_offset)"))
        .withColumn(
            "order_ts",
            F.expr("cast(order_date as timestamp) + make_interval(0,0,0,0, cast(rand(4)*23 as int), cast(rand(5)*59 as int), 0)"),
        )
        .withColumn(
            "customer_id",
            F.concat(F.lit("C"), F.lpad(((F.rand(6) * n_customers).cast("int") + 1).cast("string"), 7, "0")),
        )
        # 1% of orders have no customer_id at all -> NULL join-key practice
        .withColumn("customer_id", F.when(F.rand(8) < 0.01, F.lit(None)).otherwise(F.col("customer_id")))
        .withColumn(
            "status",
            F.when(F.rand(9) < 0.06, "CANCELLED").when(F.rand(10) < 0.10, "RETURNED").otherwise("COMPLETED"),
        )
        .withColumn(
            "channel",
            F.element_at(F.array(F.lit("web"), F.lit("mobile"), F.lit("store")), (F.pmod(F.col("id"), F.lit(3)) + 1).cast("int")),
        )
        .withColumn("amount", F.round(F.rand(12) * 800 + 5, 2))
        # 0.5% NULL amounts -> aggregation-with-NULL practice
        .withColumn("amount", F.when(F.rand(13) < 0.005, F.lit(None)).otherwise(F.col("amount")))
        # late arrivals: normally ingested same day, sometimes up to 3 days late
        .withColumn("ingest_date", F.expr("date_add(order_date, case when rand(14) < 0.03 then cast(rand(15)*3 as int) + 1 else 0 end)"))
        .withColumn("updated_at", F.col("order_ts"))
        .drop("id", "day_offset")
    )

    # ~2% exact duplicates (same order_id, later updated_at) -> dedup practice
    dupes = (
        orders.sample(fraction=0.02, seed=21)
        .withColumn("updated_at", F.expr("updated_at + make_interval(0,0,0,0,2,0,0)"))
        .withColumn("status", F.lit("COMPLETED"))
    )
    return orders.unionByName(dupes)


def _order_items(spark, n: int, n_orders: int, n_products: int):
    return (
        spark.range(1, n + 1)
        .withColumn("order_item_id", F.concat(F.lit("OI"), F.lpad(F.col("id").cast("string"), 12, "0")))
        # 0.5% point at an order_id that was never created -> orphan / referential-integrity practice
        .withColumn("order_seq", F.when(F.rand(31) < 0.005, F.lit(n_orders * 10)).otherwise((F.rand(32) * n_orders).cast("int") + 1))
        .withColumn("order_id", F.concat(F.lit("O"), F.lpad(F.col("order_seq").cast("string"), 10, "0")))
        .withColumn("product_id", F.concat(F.lit("P"), F.lpad(((F.rand(33) * n_products).cast("int") + 1).cast("string"), 6, "0")))
        .withColumn("quantity", (F.rand(34) * 4).cast("int") + 1)
        .withColumn("unit_price", F.round(F.rand(35) * 490 + 10, 2))
        .withColumn("discount_pct", F.when(F.rand(36) < 0.2, F.round(F.rand(37) * 0.3, 2)).otherwise(F.lit(0.0)))
        .drop("id", "order_seq")
    )


def _events(spark, n: int, n_customers: int):
    """Clickstream. Heavily skewed on customer_id — C0000001 is the guest bucket."""
    return (
        spark.range(1, n + 1)
        .withColumn("event_id", F.concat(F.lit("E"), F.lpad(F.col("id").cast("string"), 12, "0")))
        .withColumn(
            "customer_id",
            F.when(F.rand(41) < 0.40, F.lit("C0000001")).otherwise(
                F.concat(F.lit("C"), F.lpad(((F.rand(42) * n_customers).cast("int") + 1).cast("string"), 7, "0"))
            ),
        )
        .withColumn(
            "event_type",
            F.element_at(
                F.array(*[F.lit(e) for e in ["page_view", "add_to_cart", "search", "checkout", "purchase"]]),
                (F.pmod((F.rand(43) * 100).cast("int"), F.lit(5)) + 1).cast("int"),
            ),
        )
        .withColumn("event_date", F.expr(f"date_add(to_date('{START_DATE}'), cast(rand(44) * {N_DAYS} as int))"))
        .withColumn(
            "event_ts",
            F.expr("cast(event_date as timestamp) + make_interval(0,0,0,0, cast(rand(45)*23 as int), cast(rand(46)*59 as int), 0)"),
        )
        .withColumn("session_id", F.concat(F.lit("S"), F.lpad(((F.rand(47) * n / 20).cast("int") + 1).cast("string"), 10, "0")))
        .withColumn("device", F.when(F.rand(48) < 0.6, "mobile").when(F.rand(49) < 0.8, "desktop").otherwise("tablet"))
        .withColumn("product_id", F.when(F.rand(50) < 0.7, F.concat(F.lit("P"), F.lpad(((F.rand(51) * 2000).cast("int") + 1).cast("string"), 6, "0"))))
        .drop("id")
    )


def _write_messy_csv(target: Path, rows: int = 500) -> None:
    """Hand-rolled dirty CSV for the Python parsing day — quotes, bad dates, blanks."""
    rnd = random.Random(99)
    cities = ['Stockholm', 'Bangalore', 'Berlin, DE', 'London "The City"', 'Austin']
    lines = ["supplier_id,supplier_name,city,contract_start,active,credit_limit"]
    for i in range(1, rows + 1):
        city = rnd.choice(cities)
        quoted = f'"{city}"' if ("," in city or '"' in city) else city
        quoted = quoted.replace('""The City""', '""The City""') if '"' in city else quoted
        if '"' in city:
            quoted = '"' + city.replace('"', '""') + '"'
        date = rnd.choice(["2024-03-01", "01/03/2024", "2024-13-45", "", "2023-11-30"])
        active = rnd.choice(["true", "TRUE", "1", "yes", "N", ""])
        limit = rnd.choice(["10000", "20 000", "", "1e4", "-500", "35000.50"])
        lines.append(f"S{i:04d},Supplier {i} & Co,{quoted},{date},{active},{limit}")
        if i % 97 == 0:
            lines.append("")  # blank line
        if i % 151 == 0:
            lines.append(f"S{i:04d},TruncatedRow")  # too few columns
    target.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_messy_json(target: Path, rows: int = 400) -> None:
    """JSON lines with nesting and a few unparseable rows."""
    rnd = random.Random(101)
    out = []
    for i in range(1, rows + 1):
        rec = {
            "ticket_id": f"T{i:07d}",
            "customer_id": f"C{rnd.randint(1, 5000):07d}",
            "opened_at": f"2026-01-{rnd.randint(1, 14):02d}T{rnd.randint(0,23):02d}:15:00Z",
            "priority": rnd.choice(["P1", "P2", "P3", None]),
            "tags": rnd.sample(["billing", "delivery", "refund", "app", "fraud"], k=rnd.randint(0, 3)),
            "meta": {"channel": rnd.choice(["email", "chat", "phone"]), "csat": rnd.choice([1, 2, 3, 4, 5, None])},
        }
        if i % 137 == 0:
            out.append('{"ticket_id": "BROKEN", "meta": {')  # malformed
        else:
            out.append(json.dumps(rec))
    target.write_text("\n".join(out) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate the practice dataset")
    parser.add_argument("--scale", type=float, default=1.0, help="row multiplier (default 1.0)")
    parser.add_argument("--keep", action="store_true", help="do not wipe data/ first")
    args = parser.parse_args()

    s = args.scale
    n_customers = int(5_000 * s)
    n_products = int(2_000 * s)
    n_orders = int(200_000 * s)
    n_items = int(500_000 * s)
    n_events = int(1_000_000 * s)

    if DATA_DIR.exists() and not args.keep:
        shutil.rmtree(DATA_DIR)
    (DATA_DIR / "raw").mkdir(parents=True, exist_ok=True)

    spark = get_spark("datagen", shuffle_partitions=8)

    print(f"customers   -> {n_customers * len(SNAPSHOT_DATES):>9,} rows ({len(SNAPSHOT_DATES)} snapshots)")
    _customers(spark, n_customers).write.mode("overwrite").partitionBy("snapshot_date").parquet(
        str(DATA_DIR / "customers")
    )

    print(f"products    -> {n_products:>9,} rows")
    _products(spark, n_products).write.mode("overwrite").parquet(str(DATA_DIR / "products"))

    print(f"orders      -> {n_orders:>9,} rows (+2% dupes)")
    _orders(spark, n_orders, n_customers).write.mode("overwrite").partitionBy("order_date").parquet(
        str(DATA_DIR / "orders")
    )

    print(f"order_items -> {n_items:>9,} rows")
    _order_items(spark, n_items, n_orders, n_products).write.mode("overwrite").parquet(
        str(DATA_DIR / "order_items")
    )

    print(f"events      -> {n_events:>9,} rows (skewed, many small files on purpose)")
    _events(spark, n_events, n_customers).repartition(120).write.mode("overwrite").parquet(
        str(DATA_DIR / "events")
    )

    print("raw/suppliers.csv, raw/tickets.json -> messy text for parsing practice")
    _write_messy_csv(DATA_DIR / "raw" / "suppliers.csv")
    _write_messy_json(DATA_DIR / "raw" / "tickets.json")

    print(f"\nDone. Data root: {DATA_DIR}")
    spark.stop()


if __name__ == "__main__":
    main()
