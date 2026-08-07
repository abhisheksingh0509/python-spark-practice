"""Day 06 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import exercises.day06_sql_windows as ex  # noqa: E402

DEDUPED = """
WITH deduped AS (
  SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, status ASC) AS rn
    FROM orders
  ) WHERE rn = 1
),
completed AS (SELECT * FROM deduped WHERE status = 'COMPLETED'),
daily AS (
  SELECT order_date, SUM(COALESCE(amount,0)) AS daily_revenue
  FROM completed GROUP BY order_date
)
"""

ex.Q1_DEDUPE = """
SELECT order_id, amount, status
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, status ASC) AS rn
  FROM orders
)
WHERE rn = 1
  AND order_id IN ('O0000000001','O0000000002','O0000000003','O0000000004','O0000000005')
ORDER BY order_id
-- The rn filter cannot live in the same WHERE as the window: windows are evaluated AFTER
-- WHERE, in the SELECT phase. Hence the subquery (or QUALIFY on engines that have it).
"""

ex.Q2_RANK_IN_COUNTRY = DEDUPED + """
, rev AS (
  SELECT c.customer_id, c.city, SUM(COALESCE(o.amount,0)) AS revenue
  FROM completed o
  JOIN customers c ON o.customer_id = c.customer_id AND c.snapshot_date = DATE '2026-01-03'
  GROUP BY c.customer_id, c.city
)
SELECT customer_id, city, revenue, rnk FROM (
  SELECT *, DENSE_RANK() OVER (PARTITION BY city ORDER BY revenue DESC) AS rnk FROM rev
)
WHERE rnk <= 3
ORDER BY city, rnk, customer_id
"""

ex.Q3_RUNNING_TOTAL = DEDUPED + """
SELECT order_date, daily_revenue,
       SUM(daily_revenue) OVER (ORDER BY order_date
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_revenue
FROM daily
ORDER BY order_date
-- The explicit ROWS frame is not decoration: the default with ORDER BY is RANGE, which
-- includes every peer row sharing the order value.
"""

ex.Q4_DAY_OVER_DAY = DEDUPED + """
SELECT order_date, daily_revenue,
       LAG(daily_revenue) OVER (ORDER BY order_date) AS prev_revenue,
       daily_revenue - LAG(daily_revenue) OVER (ORDER BY order_date) AS delta
FROM daily
ORDER BY order_date
"""

ex.Q5_STREAKS = DEDUPED + """
, d AS (SELECT DISTINCT customer_id, order_date FROM completed),
  grouped AS (
    SELECT customer_id, order_date,
           DATE_SUB(order_date,
                    CAST(ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_date) AS INT)) AS grp
    FROM d
  ),
  runs AS (SELECT customer_id, grp, COUNT(*) AS l FROM grouped GROUP BY customer_id, grp)
SELECT customer_id, MAX(l) AS streak_len
FROM runs
GROUP BY customer_id
HAVING MAX(l) >= 6
ORDER BY streak_len DESC, customer_id
-- DISTINCT first is mandatory: a duplicate date shifts row_number and breaks the arithmetic.
"""

ex.Q6_TOP_PRODUCT_PER_CATEGORY = """
WITH rev AS (
  SELECT p.category, i.product_id,
         SUM(i.quantity * i.unit_price * (1 - i.discount_pct)) AS revenue
  FROM order_items i
  JOIN products p ON i.product_id = p.product_id
  GROUP BY p.category, i.product_id
)
SELECT category, product_id, revenue, rn FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY category ORDER BY revenue DESC, product_id ASC) AS rn
  FROM rev
)
WHERE rn <= 2
ORDER BY category, rn
-- product_id ASC is the deterministic tiebreaker. Without it, "top product" flips between
-- runs whenever two products tie, and the dashboard looks haunted.
"""

ex.Q7_ROWS_VS_RANGE = """
SELECT rows_total, range_total FROM (
  SELECT d, amt,
         SUM(amt) OVER (ORDER BY d ROWS  BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rows_total,
         SUM(amt) OVER (ORDER BY d RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS range_total
  FROM VALUES (1, 10), (1, 20), (2, 30) AS t(d, amt)
)
WHERE d = 1 AND amt = 10
"""

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  1. Windows run after WHERE -> you always need the subquery/CTE (or QUALIFY) to filter on rn.
  2. DENSE_RANK vs RANK vs ROW_NUMBER: pick by what ties should mean, and say it out loud in
     an interview. Here ties should share a rank, so DENSE_RANK.
  3. Always write the frame explicitly. `ORDER BY x` alone means RANGE, not ROWS.
  5. Gaps-and-islands: date - row_number() is constant inside a consecutive run. Memorise this
     shape; it also solves sessionisation and "consecutive failed logins".
  6. Every ORDER BY inside a window needs a tiebreaker or the job is non-deterministic.
  7. On a tied ORDER BY column, RANGE returned 30 where ROWS returned 10. This is the most
     common silently-wrong window bug in production SQL.

Performance note: tasks 2, 5 and 6 each use a different PARTITION BY, so each needs its own
shuffle+sort. Windows sharing an identical spec are computed in a single pass — worth aligning
specs when the business logic allows.
""")
