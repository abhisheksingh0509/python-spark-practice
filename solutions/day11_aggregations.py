"""Day 11 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

import exercises.day11_aggregations as ex  # noqa: E402


def multi_grain(orders):
    orders.createOrReplaceTempView("_o")
    # One shuffle produces all three grains. Three separate groupBys would read and shuffle the
    # source three times for the same answer.
    return orders.sparkSession.sql("""
        SELECT status, channel, SUM(amount) AS revenue,
               -- grouping(c) is 1 when c is aggregated away in this set, so the sum counts how
               -- many columns were rolled up = the level. Note grouping_id() is a BITMASK
               -- (0, 1, 3 here), not a level -- a classic off-by-one-looking bug.
               CAST(grouping(status) + grouping(channel) AS INT) AS level
        FROM _o
        GROUP BY GROUPING SETS ((status, channel), (status), ())
    """)


def exact_vs_approx(events):
    return events.agg(
        F.countDistinct("customer_id").alias("exact_users"),        # full dedup shuffle
        F.approx_count_distinct("customer_id", 0.02).alias("approx_users"),  # HLL, one pass
    )


def deterministic_pick(orders):
    # max_by picks the value of one column at the row maximising another -- deterministic given
    # a unique ordering column, and no window/sort required. first() would be non-deterministic.
    return orders.groupBy("customer_id").agg(F.max_by("amount", "updated_at").alias("latest_amount"))


def stable_pivot(orders):
    # The explicit value list does two things: skips the extra discovery job, and freezes the
    # output schema so a channel appearing or vanishing cannot break every downstream consumer.
    return (orders.groupBy("status")
            .pivot("channel", ["mobile", "store", "web"])
            .agg(F.sum("amount")))


def top_n_per_group(items, products, n=3):
    agg = (items.join(products.select("product_id", "category"), "product_id")
           .groupBy("category", "product_id")
           .agg(F.sum("quantity").alias("qty")))
    # Build a sorted array of structs per category, slice to n, then explode. The struct field
    # order IS the sort order, so (-qty, product_id) gives qty DESC then product_id ASC --
    # negating qty is the trick that lets one sort_array do a mixed-direction sort.
    ranked = (agg.groupBy("category")
              .agg(F.slice(F.sort_array(F.collect_list(F.struct(
                  (-F.col("qty")).alias("neg_qty"), F.col("product_id"), F.col("qty")))),
                  1, n).alias("top"))
              .select("category", F.posexplode("top").alias("pos", "e")))
    return ranked.select("category", F.col("e.product_id"), F.col("e.qty"),
                         (F.col("pos") + 1).alias("rank_in_cat"))


ex.multi_grain = multi_grain
ex.exact_vs_approx = exact_vs_approx
ex.deterministic_pick = deterministic_pick
ex.stable_pivot = stable_pivot
ex.top_n_per_group = top_n_per_group

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  1. GROUPING SETS / CUBE / ROLLUP compute every rollup level in one shuffle. grouping_id()
     tells you which level a row belongs to -- essential, because a NULL in `channel` at
     level 1 means "all channels", not "channel unknown".
  2. approx_count_distinct is mergeable: store per-day HLL sketches and you can answer weekly
     and monthly uniques without rescanning. Exact distinct cannot do that.
  3. first()/last() without an ordering are non-deterministic. max_by/min_by are the fix, and
     they avoid the window shuffle entirely.
  4. pivot without a value list runs an extra job AND gives you an unstable schema.
  5. collect_list holds an entire group in one executor's memory -- fine here (a few thousand
     products per category), lethal on a skewed key. For big groups, use a window or a
     two-stage salted aggregation instead.
""")
