"""Day 03 — solutions. Self-contained (the exercise's TableSpec is deliberately incomplete)."""

from __future__ import annotations

import sys
from dataclasses import dataclass, fields
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.asserts import assert_equal, check, header  # noqa: E402


class ValidationError(Exception):
    def __init__(self, field_name: str, message: str) -> None:
        self.field_name = field_name
        self.message = message
        super().__init__(f"{field_name}: {message}")


@dataclass(frozen=True)
class TableSpec:
    name: str
    primary_key: tuple[str, ...]
    partition_col: str | None = None
    scd_type: int = 1
    dq_rules: tuple[str, ...] = ()

    @classmethod
    def from_dict(cls, d: dict) -> "TableSpec":
        known = {f.name for f in fields(cls)}
        unknown = set(d) - known
        if unknown:
            # Fail loud on a config typo. Silently ignoring it is how "partition_col" gets
            # misspelled and a table quietly writes unpartitioned for six months.
            bad = sorted(unknown)[0]
            raise ValidationError(bad, f"unknown key; expected one of {sorted(known)}")
        if not d.get("name"):
            raise ValidationError("name", "is required and must be non-empty")
        if not d.get("primary_key"):
            raise ValidationError("primary_key", "is required and must be non-empty")
        return cls(
            name=d["name"],
            primary_key=tuple(d["primary_key"]),          # tuple keeps the instance hashable
            partition_col=d.get("partition_col"),
            scd_type=d.get("scd_type", 1),
            dq_rules=tuple(d.get("dq_rules", ())),
        )

    @property
    def is_scd2(self) -> bool:
        return self.scd_type == 2

    @staticmethod
    def merge_key_expr(keys: tuple[str, ...], left: str = "t", right: str = "s") -> str:
        return " AND ".join(f"{left}.{k} = {right}.{k}" for k in keys)


def normalise_status(status: str | None) -> str:
    if status is None:
        return "UNKNOWN"
    cleaned = status.strip().upper()
    return cleaned or "UNKNOWN"


_RULES = {
    "amount_non_negative": lambda r: r.get("amount") is not None and r["amount"] < 0,
    "customer_id_present": lambda r: not r.get("customer_id"),
    "status_known": lambda r: normalise_status(r.get("status")) == "UNKNOWN",
}


def apply_dq_rules(row: dict, rules: tuple[str, ...]) -> list[str]:
    unknown = [r for r in rules if r not in _RULES]
    if unknown:
        raise ValidationError("rules", f"unknown rule(s): {unknown}")
    return [name for name in rules if _RULES[name](row)]


def main() -> None:
    header("Day 03 — solutions")

    def t1():
        spec = TableSpec(name="orders", primary_key=("order_id",), partition_col="order_date", scd_type=1)
        assert_equal(spec.name, "orders")
        assert_equal(len({spec, TableSpec(name="orders", primary_key=("order_id",),
                                          partition_col="order_date", scd_type=1)}), 1)
        try:
            spec.name = "x"  # type: ignore[misc]
        except Exception as exc:
            assert_equal(type(exc).__name__, "FrozenInstanceError")
        else:
            raise AssertionError("frozen dataclass allowed mutation")

    def t2():
        spec = TableSpec.from_dict({"name": "customers", "primary_key": ["customer_id"], "scd_type": 2})
        assert_equal(spec.primary_key, ("customer_id",))
        for bad, fld in [({"primary_key": ["x"]}, "name"),
                         ({"name": "t"}, "primary_key"),
                         ({"name": "t", "primary_key": ["x"], "partitoin_col": "d"}, "partitoin_col")]:
            try:
                TableSpec.from_dict(bad)
            except ValidationError as exc:
                assert_equal(exc.field_name, fld)
            else:
                raise AssertionError(f"expected ValidationError for {bad}")

    def t3():
        assert_equal(TableSpec.from_dict({"name": "c", "primary_key": ["id"], "scd_type": 2}).is_scd2, True)
        assert_equal(TableSpec.from_dict({"name": "c", "primary_key": ["id"]}).is_scd2, False)
        assert_equal(TableSpec.merge_key_expr(("a", "b")), "t.a = s.a AND t.b = s.b")

    def t4():
        exc = ValidationError("partition_col", "must be a date column")
        assert_equal(exc.field_name, "partition_col")
        assert_equal("partition_col" in str(exc) and "date column" in str(exc), True)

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

    print("""
Notes worth internalising
  - frozen=True gives you hashability + "config can't be mutated mid-run" for free.
  - Rejecting unknown config keys turns a silent misconfiguration into a startup failure.
  - The rules registry (dict of name -> predicate) is how you make DQ config-driven instead
    of a 300-line if/elif. Same pattern scales to Spark expressions.
  - Every function here is pure, so every one is trivially unit-testable. That is the point.
""")


if __name__ == "__main__":
    main()
