"""Day 05 — solutions. The reference SQL for each task, then the same checker."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import exercises.day05_sql_fundamentals as ex  # noqa: E402

# A reusable deduplicated-orders CTE. Note the deterministic tiebreaker on status:
# without it, two rows with identical updated_at make the result vary between runs.
DEDUPED_CTE = """
WITH deduped AS (
  SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, status ASC) AS rn
    FROM orders
  ) WHERE rn = 1
)
"""

ex.Q1_REVENUE_BY_STATUS = """
SELECT status,
       COUNT(*)    AS order_count,   -- counts rows, including NULL-amount rows
       SUM(amount) AS revenue        -- silently skips NULL amounts: count and sum disagree
FROM orders
GROUP BY status
"""

ex.Q2_COMPLETED_BY_CHANNEL = """
SELECT channel, COUNT(*) AS order_count
FROM orders
WHERE status = 'COMPLETED'
  AND order_date = DATE '2026-01-05'   -- WHERE, not HAVING: filters before the aggregate,
GROUP BY channel                       -- and order_date is a partition column -> partition pruning
"""

ex.Q3_ORDERS_WITHOUT_ITEMS = """
SELECT COUNT(*) AS missing_orders
FROM (SELECT DISTINCT order_id FROM orders) o
WHERE NOT EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.order_id)
-- NOT EXISTS, never NOT IN: if order_items.order_id had a single NULL,
-- NOT IN would return zero rows and no error.
"""

ex.Q4_ORPHAN_ITEMS = """
SELECT COUNT(*) AS orphan_items
FROM order_items i
WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.order_id = i.order_id)
"""

ex.Q5_NULL_CUSTOMER_LOSS = """
SELECT
  (SELECT COUNT(*) FROM orders o
     JOIN customers c ON o.customer_id = c.customer_id
    WHERE c.snapshot_date = DATE '2026-01-03')                       AS inner_rows,
  (SELECT COUNT(*) FROM orders o
     LEFT JOIN (SELECT * FROM customers WHERE snapshot_date = DATE '2026-01-03') c
            ON o.customer_id = c.customer_id)                        AS left_rows
-- The inner join silently drops every order with a NULL customer_id. At 1% of a fact table
-- that is a revenue miss nobody notices until month-end reconciliation.
"""

ex.Q6_DEDUPED_REVENUE = DEDUPED_CTE + """
SELECT COUNT(*) AS order_count, SUM(COALESCE(amount, 0)) AS revenue
FROM deduped
WHERE status = 'COMPLETED'
"""

ex.Q7_SEGMENT_HAVING = DEDUPED_CTE + """
SELECT c.segment,
       COUNT(DISTINCT d.customer_id)   AS customers,
       SUM(COALESCE(d.amount, 0))      AS revenue
FROM deduped d
JOIN customers c
  ON d.customer_id = c.customer_id
 AND c.snapshot_date = DATE '2026-01-03'
WHERE d.status = 'COMPLETED'
GROUP BY c.segment
HAVING SUM(COALESCE(d.amount, 0)) > 1000000   -- HAVING: the predicate is on an aggregate
"""

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  1. COUNT(*) and SUM(amount) disagree because SUM ignores NULLs. If someone divides them to
     get an average basket, they get the wrong number. AVG(amount) also divides by the
     non-null count, not the row count.
  2. Filtering on order_date (the partition column) in WHERE gives partition pruning; the same
     predicate in HAVING would read every partition first.
  3/4. Anti-joins in both directions tell you two different data quality stories: orders with
     no items (incomplete ingest) vs items with no order (referential integrity break).
  5. This is the single most valuable habit in the file: whenever you write an INNER JOIN on a
     nullable key, know the row count you are dropping.
  6. Dedup BEFORE aggregating. Reversing that inflates revenue by the duplicate rate (~2% here).
  7. The join to a specific snapshot_date is deliberate — joining all three snapshots would
     triple every order. Always pin the snapshot or use is_current.
""")
