"""Day 01 — solutions."""

from __future__ import annotations

import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from exercises.day01_python_core import ORDERS  # noqa: E402
from src.asserts import assert_equal, check, header  # noqa: E402


def revenue_by_country(orders):
    out = defaultdict(float)
    for r in orders:
        if r["status"] == "COMPLETED":
            out[r["country"]] += r["amount"]
    return dict(out)


def dedupe_keep_order(orders):
    seen = set()
    out = []
    for r in orders:
        if r["order_id"] not in seen:   # O(1) membership; a list here would be O(n^2)
            seen.add(r["order_id"])
            out.append(r)
    return out


def top_n_customers(orders, n):
    totals = defaultdict(float)
    for r in dedupe_keep_order(orders):          # dedupe BEFORE aggregating
        if r["status"] == "COMPLETED":
            totals[r["customer"]] += r["amount"]
    # -amount for desc, name for the asc tiebreak -> one stable, deterministic sort
    return sorted(totals.items(), key=lambda kv: (-kv[1], kv[0]))[:n]


def index_by(rows, key):
    out = defaultdict(list)
    for r in rows:
        out[r[key]].append(r)
    return dict(out)


def sort_multi(orders):
    return [r["order_id"] for r in sorted(orders, key=lambda r: (-r["amount"], r["order_id"]))]


def pairwise_deltas(amounts):
    return [b - a for a, b in zip(amounts, amounts[1:])]


def flatten_counts(nested):
    return {(outer, inner): v for outer, d in nested.items() for inner, v in d.items()}


def main():
    header("Day 01 — solutions")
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
    print("""
Notes worth internalising
  2. `seen` must be a set. With a list this is O(n^2) — the single most common cause of a
     "slow Python script" on a few million rows.
  3. Deduping before aggregating is the same bug class as Spark: aggregate first and your
     revenue is silently inflated by the duplicate rate.
  5. One sort with a tuple key beats two sorts, and `-amount` only works for numerics — for a
     desc string you need two stable sorts (secondary first).
""")


if __name__ == "__main__":
    main()
