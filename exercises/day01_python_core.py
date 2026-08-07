"""Day 01 — Python core data structures. No Spark needed.

Run:  python exercises/day01_python_core.py
Goal: every line prints PASS. Then read solutions/day01_python_core.py and diff.

Constraint for today: no pandas, no imports beyond the standard library.
"""

from __future__ import annotations

import sys
from collections import Counter, defaultdict  # noqa: F401  (you may or may not need these)
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.asserts import assert_equal, check, header  # noqa: E402

ORDERS = [
    {"order_id": "O1", "customer": "alice", "country": "SE", "amount": 120.0, "status": "COMPLETED"},
    {"order_id": "O2", "customer": "bob", "country": "IN", "amount": 80.5, "status": "COMPLETED"},
    {"order_id": "O3", "customer": "alice", "country": "SE", "amount": 45.0, "status": "CANCELLED"},
    {"order_id": "O4", "customer": "carol", "country": "IN", "amount": 210.0, "status": "COMPLETED"},
    {"order_id": "O5", "customer": "bob", "country": "IN", "amount": 80.5, "status": "COMPLETED"},
    {"order_id": "O2", "customer": "bob", "country": "IN", "amount": 80.5, "status": "COMPLETED"},  # dup
]


def revenue_by_country(orders: list[dict]) -> dict[str, float]:
    """Task 1. Total `amount` per country, COMPLETED orders only. Do NOT deduplicate.

    TODO: return {"SE": 120.0, "IN": 451.5}. Use a defaultdict or Counter, not a manual
    `if k not in d` dance.

    Note the IN total is inflated — O2 appears twice. Compare with task 3, which dedupes
    first. That 80.50 is exactly the class of silent error a 2% duplicate rate puts into a
    revenue report.
    """
    raise NotImplementedError


def dedupe_keep_order(orders: list[dict]) -> list[dict]:
    """Task 2. Drop rows whose `order_id` was already seen, preserving input order.

    TODO: O(n), using a set for membership. Returning a list of the 5 unique-by-order_id dicts.
    """
    raise NotImplementedError


def top_n_customers(orders: list[dict], n: int) -> list[tuple[str, float]]:
    """Task 3. Top n customers by total COMPLETED amount, ties broken by customer name ascending.

    TODO: return [("carol", 210.0), ("bob", 161.0)] for n=2.
    Deduplicate first — O2 appears twice and must only count once.
    """
    raise NotImplementedError


def index_by(rows: list[dict], key: str) -> dict[str, list[dict]]:
    """Task 4. Group rows into {key_value: [rows...]} preserving input order within each group.

    TODO: this is the in-memory equivalent of a GROUP BY, and the building block for a
    broadcast-side lookup. Do not sort.
    """
    raise NotImplementedError


def sort_multi(orders: list[dict]) -> list[str]:
    """Task 5. Return order_ids sorted by amount DESC, then order_id ASC.

    TODO: one sort, one key function. Expected: ['O4', 'O1', 'O2', 'O2', 'O5', 'O3'].
    """
    raise NotImplementedError


def pairwise_deltas(amounts: list[float]) -> list[float]:
    """Task 6. Difference between each consecutive pair: [1, 4, 9] -> [3.0, 5.0].

    TODO: the pure-Python version of LAG(). No index arithmetic — use zip.
    """
    raise NotImplementedError


def flatten_counts(nested: dict[str, dict[str, int]]) -> dict[tuple[str, str], int]:
    """Task 7. {"SE": {"web": 2}} -> {("SE", "web"): 2}.

    TODO: composite tuple keys — the pattern you use for an in-memory lookup on a compound key.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 01 — Python core")

    check("1. revenue_by_country", lambda: assert_equal(revenue_by_country(ORDERS), {"SE": 120.0, "IN": 451.5}))
    check("2. dedupe_keep_order", lambda: assert_equal([r["order_id"] for r in dedupe_keep_order(ORDERS)],
                                                       ["O1", "O2", "O3", "O4", "O5"]))
    check("3. top_n_customers", lambda: assert_equal(top_n_customers(ORDERS, 2), [("carol", 210.0), ("bob", 161.0)]))
    check("4. index_by", lambda: assert_equal({k: len(v) for k, v in index_by(ORDERS, "country").items()},
                                              {"SE": 2, "IN": 4}))
    check("5. sort_multi", lambda: assert_equal(sort_multi(ORDERS), ["O4", "O1", "O2", "O2", "O5", "O3"]))
    check("6. pairwise_deltas", lambda: assert_equal(pairwise_deltas([1.0, 4.0, 9.0]), [3.0, 5.0]))
    check("7. flatten_counts", lambda: assert_equal(flatten_counts({"SE": {"web": 2}, "IN": {"app": 3, "web": 1}}),
                                                    {("SE", "web"): 2, ("IN", "app"): 3, ("IN", "web"): 1}))

    print("\nRecall (say these out loud): qa/week1.md Day 1 — Q1, Q3, Q5, Q8")


if __name__ == "__main__":
    main()
