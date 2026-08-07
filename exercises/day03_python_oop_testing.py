"""Day 03 — OOP, dataclasses, typing, exceptions, testable design.

Run:  python exercises/day03_python_oop_testing.py
Then: pytest tests/ -q      (day 3 also ships a real pytest suite)

Theme: the shape of code that is *testable*. Pure transform functions, config as typed
objects, errors that carry context. This is the structure your Spark jobs should have.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass, field
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.asserts import assert_equal, check, header  # noqa: E402


class ValidationError(Exception):
    """Raised when a TableSpec is malformed. Carries the offending field."""

    def __init__(self, field_name: str, message: str) -> None:
        # TODO (task 4): store field_name, build a useful str(), call super().__init__
        raise NotImplementedError


@dataclass(frozen=True)
class TableSpec:
    """Task 1. A frozen, hashable config object describing one table in the pipeline.

    Fields: name (str), primary_key (tuple[str, ...]), partition_col (str | None = None),
            scd_type (int = 1), dq_rules (tuple[str, ...] = ()).

    TODO: declare the fields with types and defaults. Frozen so it can go in a set / dict key
    and so nobody mutates shared config halfway through a run.
    """

    name: str
    # TODO: add the remaining fields


    @classmethod
    def from_dict(cls, d: dict) -> "TableSpec":
        """Task 2. Alternative constructor. Convert list fields to tuples so it stays hashable.

        TODO: raise ValidationError("name", ...) if name is missing/empty,
              and ValidationError("primary_key", ...) if primary_key is missing/empty.
              Reject unknown keys with ValidationError too — silent typos in config are a
              classic "why is my partition column ignored" bug.
        """
        raise NotImplementedError

    @property
    def is_scd2(self) -> bool:
        """Task 3. True when scd_type == 2."""
        raise NotImplementedError

    @staticmethod
    def merge_key_expr(keys: tuple[str, ...], left: str = "t", right: str = "s") -> str:
        """Task 3b. Build 't.a = s.a AND t.b = s.b' from ('a','b').

        TODO: a pure helper that belongs to the class but needs no instance -> staticmethod.
        """
        raise NotImplementedError


def normalise_status(status: str | None) -> str:
    """Task 5. Pure transform: strip, uppercase, map None/'' to 'UNKNOWN'.

    TODO: the kind of tiny pure function that should have a unit test and usually doesn't.
    """
    raise NotImplementedError


def apply_dq_rules(row: dict, rules: tuple[str, ...]) -> list[str]:
    """Task 6. Return the list of rule names the row VIOLATES, in the order given.

    Supported rules:
      "amount_non_negative"  -> violated when row['amount'] is not None and < 0
      "customer_id_present"  -> violated when row['customer_id'] is None or ''
      "status_known"         -> violated when normalise_status(row['status']) == 'UNKNOWN'

    TODO: unknown rule names must raise ValidationError('rules', ...) — fail loud on a
    config typo rather than silently checking nothing.
    """
    raise NotImplementedError


def main() -> None:
    header("Day 03 — OOP & testable design")

    def t1():
        spec = TableSpec(name="orders", primary_key=("order_id",), partition_col="order_date", scd_type=1)
        assert_equal(spec.name, "orders")
        assert_equal(spec.partition_col, "order_date")
        assert_equal(spec.scd_type, 1)
        assert_equal(len({spec, TableSpec(name="orders", primary_key=("order_id",),
                                          partition_col="order_date", scd_type=1)}), 1,
                     "frozen dataclass must be hashable and value-equal")
        try:
            spec.name = "x"  # type: ignore[misc]
        except Exception as exc:
            assert_equal(type(exc).__name__, "FrozenInstanceError", "frozen must reject mutation")
        else:
            raise AssertionError("frozen dataclass allowed mutation")

    def t2():
        spec = TableSpec.from_dict({"name": "customers", "primary_key": ["customer_id"], "scd_type": 2})
        assert_equal(spec.primary_key, ("customer_id",), "list must become a tuple")
        assert_equal(spec.scd_type, 2)
        for bad, fld in [({"primary_key": ["x"]}, "name"),
                         ({"name": "t"}, "primary_key"),
                         ({"name": "t", "primary_key": ["x"], "partitoin_col": "d"}, "partitoin_col")]:
            try:
                TableSpec.from_dict(bad)
            except ValidationError as exc:
                assert_equal(exc.field_name, fld, f"wrong field flagged for {bad}")
            else:
                raise AssertionError(f"expected ValidationError for {bad}")

    def t3():
        assert_equal(TableSpec.from_dict({"name": "c", "primary_key": ["id"], "scd_type": 2}).is_scd2, True)
        assert_equal(TableSpec.from_dict({"name": "c", "primary_key": ["id"]}).is_scd2, False)
        assert_equal(TableSpec.merge_key_expr(("a", "b")), "t.a = s.a AND t.b = s.b")

    def t4():
        exc = ValidationError("partition_col", "must be a date column")
        assert_equal(exc.field_name, "partition_col")
        assert_equal("partition_col" in str(exc) and "date column" in str(exc), True,
                     "str(exc) must name the field and the reason")

    def t5():
        assert_equal([normalise_status(s) for s in ["  completed ", "CANCELLED", None, ""]],
                     ["COMPLETED", "CANCELLED", "UNKNOWN", "UNKNOWN"])

    def t6():
        rules = ("amount_non_negative", "customer_id_present", "status_known")
        assert_equal(apply_dq_rules({"amount": 10.0, "customer_id": "C1", "status": "completed"}, rules), [])
        assert_equal(apply_dq_rules({"amount": -1.0, "customer_id": None, "status": ""}, rules), list(rules))
        assert_equal(apply_dq_rules({"amount": None, "customer_id": "C1", "status": "COMPLETED"}, rules), [])
        try:
            apply_dq_rules({"amount": 1.0, "customer_id": "C1", "status": "OK"}, ("no_such_rule",))
        except ValidationError as exc:
            assert_equal(exc.field_name, "rules")
        else:
            raise AssertionError("unknown rule must raise")

    for name, fn in [("1. TableSpec frozen dataclass", t1), ("2. from_dict classmethod", t2),
                     ("3. property + staticmethod", t3), ("4. ValidationError", t4),
                     ("5. normalise_status", t5), ("6. apply_dq_rules", t6)]:
        check(name, fn)

    print("\nNow run: pytest tests/ -q     (and read tests/test_day03.py — that's the shape your job tests take)")
    print("Recall: qa/week1.md Day 3 — Q1, Q5, Q6, Q8")


if __name__ == "__main__":
    main()
