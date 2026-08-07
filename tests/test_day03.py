"""This is the shape a real Spark pipeline test suite takes. Read it, then copy it.

Two layers:
  * pure-Python tests    -- fast, no Spark, cover the business rules
  * Spark transform test -- session-scoped fixture, tiny in-code DataFrame, exact assertions

Note what is NOT here: no reads from data/, no writes anywhere, no network. The transform
under test is a pure DataFrame -> DataFrame function, which is the only reason it's testable.

Run:  pytest tests/ -q
"""

from __future__ import annotations

import pytest

from solutions.day03_python_oop_testing import (
    TableSpec,
    ValidationError,
    apply_dq_rules,
    normalise_status,
)


# ---------------------------------------------------------------- pure python

@pytest.mark.parametrize(
    "raw,expected",
    [("  completed ", "COMPLETED"), ("CANCELLED", "CANCELLED"), (None, "UNKNOWN"), ("", "UNKNOWN")],
)
def test_normalise_status(raw, expected):
    assert normalise_status(raw) == expected


def test_from_dict_rejects_unknown_key():
    with pytest.raises(ValidationError) as exc:
        TableSpec.from_dict({"name": "t", "primary_key": ["id"], "partitoin_col": "d"})
    assert exc.value.field_name == "partitoin_col"


def test_spec_is_hashable_and_value_equal():
    a = TableSpec(name="orders", primary_key=("order_id",))
    b = TableSpec(name="orders", primary_key=("order_id",))
    assert a == b and len({a, b}) == 1


def test_dq_rules_flags_only_violations():
    rules = ("amount_non_negative", "customer_id_present")
    assert apply_dq_rules({"amount": 5.0, "customer_id": "C1"}, rules) == []
    assert apply_dq_rules({"amount": -5.0, "customer_id": ""}, rules) == list(rules)


def test_null_amount_is_not_a_negative_amount():
    """Regression guard: NULL must not be treated as < 0. This is the edge case that
    a hand-written `if row['amount'] < 0` would crash on."""
    assert apply_dq_rules({"amount": None, "customer_id": "C1"}, ("amount_non_negative",)) == []


# ---------------------------------------------------------------- spark transform

def dedupe_latest(df, key: str, order_cols: list[str]):
    """The unit under test: keep one row per key, latest by order_cols, deterministically."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy(key).orderBy(*[F.col(c).desc() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def test_dedupe_latest_keeps_newest_and_is_deterministic(spark):
    df = spark.createDataFrame(
        [("O1", "2026-01-01", 10.0), ("O1", "2026-01-02", 99.0), ("O2", "2026-01-01", 5.0)],
        "order_id string, updated_at string, amount double",
    )
    out = dedupe_latest(df, "order_id", ["updated_at"]).orderBy("order_id").collect()
    assert [(r.order_id, r.amount) for r in out] == [("O1", 99.0), ("O2", 5.0)]


def test_dedupe_latest_on_exact_tie_needs_a_tiebreaker(spark):
    """Documents the trap: with a tie on updated_at, the winner is arbitrary unless you add
    a second ordering column. Here we assert only that exactly one row survives."""
    df = spark.createDataFrame(
        [("O1", "2026-01-01", 10.0), ("O1", "2026-01-01", 20.0)],
        "order_id string, updated_at string, amount double",
    )
    assert dedupe_latest(df, "order_id", ["updated_at"]).count() == 1
