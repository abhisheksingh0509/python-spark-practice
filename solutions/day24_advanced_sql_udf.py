"""Day 24 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.functions import pandas_udf, udf  # noqa: E402
from pyspark.sql.types import StringType  # noqa: E402

import exercises.day24_advanced_sql_udf as ex  # noqa: E402

ex.Q_SESSIONS = """
WITH flagged AS (
  SELECT customer_id, event_ts,
         CASE WHEN LAG(event_ts) OVER (PARTITION BY customer_id ORDER BY event_ts) IS NULL
                OR unix_timestamp(event_ts)
                   - unix_timestamp(LAG(event_ts) OVER (PARTITION BY customer_id ORDER BY event_ts)) > 1800
              THEN 1 ELSE 0 END AS is_new
  FROM events
  WHERE customer_id IN ('C0000007','C0000042')
),
numbered AS (
  SELECT customer_id, event_ts,
         SUM(is_new) OVER (PARTITION BY customer_id ORDER BY event_ts
                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS session_num
  FROM flagged
)
SELECT customer_id, session_num, COUNT(*) AS events,
       MIN(event_ts) AS session_start, MAX(event_ts) AS session_end
FROM numbered
GROUP BY customer_id, session_num
ORDER BY customer_id, session_num
-- Flag the boundaries, then take a running SUM of the flag to make a group id. Exactly the
-- same trick as gaps-and-islands -- name it as such in an interview.
"""

ex.Q_MOM = """
WITH rev AS (
  SELECT p.category,
         date_trunc('month', o.order_date) AS mth,
         SUM(i.quantity * i.unit_price * (1 - i.discount_pct)) AS revenue
  FROM order_items i
  JOIN products p ON i.product_id = p.product_id
  JOIN (SELECT DISTINCT order_id, order_date FROM orders WHERE status = 'COMPLETED') o
    ON i.order_id = o.order_id
  GROUP BY p.category, date_trunc('month', o.order_date)
)
SELECT category, mth, revenue,
       LAG(revenue) OVER (PARTITION BY category ORDER BY mth) AS prev_revenue,
       ROUND(100.0 * (revenue - LAG(revenue) OVER (PARTITION BY category ORDER BY mth))
             / NULLIF(LAG(revenue) OVER (PARTITION BY category ORDER BY mth), 0), 2) AS mom_pct
FROM rev
ORDER BY category, mth
-- NULLIF guards the divide-by-zero. And note what the data shows: with only one month present,
-- every prev_revenue is NULL. Months with no rows are MISSING ENTIRELY rather than zero --
-- the fix in a real warehouse is a calendar dimension left-joined in.
"""

ex.Q_CHURN = """
WITH d AS (
  SELECT DISTINCT order_id, customer_id, order_date, amount, status FROM orders
),
prior AS (
  SELECT customer_id, SUM(COALESCE(amount,0)) AS prior, COUNT(*) AS prior_orders
  FROM d WHERE status = 'COMPLETED' AND order_date BETWEEN DATE '2026-01-01' AND DATE '2026-01-07'
  GROUP BY customer_id
),
recent AS (
  SELECT customer_id, SUM(COALESCE(amount,0)) AS recent
  FROM d WHERE status = 'COMPLETED' AND order_date BETWEEN DATE '2026-01-08' AND DATE '2026-01-14'
  GROUP BY customer_id
)
SELECT p.customer_id,
       COALESCE(r.recent, 0) AS recent,
       p.prior,
       100.0 * (COALESCE(r.recent, 0) - p.prior) / p.prior AS pct_change
FROM prior p
LEFT JOIN recent r ON p.customer_id = r.customer_id   -- LEFT: a customer who vanished has no
WHERE p.prior_orders >= 4                             -- recent row at all, and that IS the churn
  AND p.prior > 0
  AND 100.0 * (COALESCE(r.recent, 0) - p.prior) / p.prior < -50
ORDER BY pct_change, customer_id
"""


def percentiles_exact_and_approx(orders):
    return orders.agg(
        F.expr("percentile(amount, 0.5)").alias("p50_exact"),            # sorts every value
        F.expr("percentile_approx(amount, 0.5, 10000)").alias("p50_approx"),   # one-pass sketch
        F.expr("percentile_approx(amount, 0.95, 10000)").alias("p95_approx"),
    )


_bucket_py = udf(lambda a: "small" if (a or 0) < 100 else ("medium" if (a or 0) < 500 else "large"),
                 StringType())


def label_python_udf(orders):
    # One JVM -> Python round trip PER ROW, plus a codegen barrier.
    return orders.select("order_id", _bucket_py(F.col("amount")).alias("bucket"))


@pandas_udf(StringType())
def _bucket_pandas(amount: pd.Series) -> pd.Series:
    a = amount.fillna(0)
    # Vectorised: one Arrow batch crosses the boundary, numpy does the work.
    return pd.Series(pd.cut(a, bins=[-float("inf"), 100, 500, float("inf")],
                            labels=["small", "medium", "large"], right=False).astype(str))


def label_pandas_udf(orders):
    return orders.select("order_id", _bucket_pandas(F.col("amount")).alias("bucket"))


def label_builtin(orders):
    # No Python at all: compiled into the generated JVM stage, fully optimisable.
    amt = F.coalesce(F.col("amount"), F.lit(0.0))
    return orders.select("order_id",
                         F.when(amt < 100, "small").when(amt < 500, "medium")
                         .otherwise("large").alias("bucket"))


ex.percentiles_exact_and_approx = percentiles_exact_and_approx
ex.label_python_udf = label_python_udf
ex.label_pandas_udf = label_pandas_udf
ex.label_builtin = label_builtin

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * The ladder, best first: built-in Column expressions -> SQL expr -> pandas/Arrow UDF ->
    mapInPandas/applyInPandas -> Scala UDF -> row-at-a-time Python UDF. Reach for the built-in
    first; the function library is much larger than most people remember.
  * A pandas UDF still crosses the JVM/Python boundary, but once per Arrow BATCH instead of
    once per row, and the work itself is vectorised. Control the batch with
    spark.sql.execution.arrow.maxRecordsPerBatch -- and remember those Python workers live
    OUTSIDE the JVM heap, in memoryOverhead.
  * BE HONEST ABOUT THE MEASUREMENT you just took: at ~200k rows on a laptop the pandas UDF
    barely beat the row-at-a-time one, because Arrow's fixed setup cost dominates and 200k
    Python calls is simply not much work. The built-in still won by ~6x. Re-run with
    `python -m src.datagen --scale 10` and the pandas/python gap opens up properly. The
    interview-grade version of this point is "vectorisation wins on volume, and it never beats
    not crossing the boundary at all" -- not a memorised "pandas UDFs are 100x faster".
  * percentile() is exact and must order every value in the group; percentile_approx() is a
    one-pass sketch with tunable accuracy. At 10 TB you ship the sketch.
  * Sessionisation, gaps-and-islands and streak detection are the same pattern wearing three
    hats: flag the boundary, running-SUM the flag, group by the result.
  * A CTE referenced multiple times in Spark is RECOMPUTED each time unless it is cached --
    unlike some databases that materialise it. That is the answer to "why did my query read the
    source three times?".
""")
