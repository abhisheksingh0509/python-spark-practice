"""Assertion helpers so each exercise can grade itself.

Every exercise file ends with a `check()` that calls these. Red means keep
going; green means move to the next task. This is the same discipline you want
in a real pipeline — the test is the spec.
"""

from __future__ import annotations

from pyspark.sql import DataFrame


class CheckFailed(AssertionError):
    pass


def _rows(df: DataFrame, order_by: list[str] | None):
    if order_by:
        df = df.orderBy(*order_by)
    return [tuple(r) for r in df.collect()]


def assert_schema(df: DataFrame, expected: dict[str, str], exact: bool = True) -> None:
    """Compare column -> simpleString type. `exact` also enforces column order."""
    actual = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    if exact and list(actual) != list(expected):
        raise CheckFailed(f"column order/set differs\n  expected: {list(expected)}\n  actual:   {list(actual)}")
    for col, typ in expected.items():
        if col not in actual:
            raise CheckFailed(f"missing column '{col}'; got {list(actual)}")
        if actual[col] != typ:
            raise CheckFailed(f"column '{col}' has type {actual[col]}, expected {typ}")


def assert_df_equal(actual: DataFrame, expected: DataFrame, order_by: list[str] | None = None) -> None:
    """Order-insensitive (when `order_by` given) row-by-row comparison."""
    if actual.columns != expected.columns:
        raise CheckFailed(f"columns differ\n  expected: {expected.columns}\n  actual:   {actual.columns}")
    a, e = _rows(actual, order_by), _rows(expected, order_by)
    if len(a) != len(e):
        raise CheckFailed(f"row count differs: expected {len(e)}, got {len(a)}")
    for i, (ra, re) in enumerate(zip(a, e)):
        if ra != re:
            raise CheckFailed(f"row {i} differs\n  expected: {re}\n  actual:   {ra}")


def assert_rows(actual: DataFrame, expected: list[tuple], order_by: list[str] | None = None) -> None:
    """Compare a DataFrame against literal tuples — the usual case in exercises."""
    a = _rows(actual, order_by)
    e = [tuple(r) for r in expected]
    if a != e:
        raise CheckFailed(f"rows differ\n  expected: {e}\n  actual:   {a}")


def assert_equal(actual, expected, label: str = "value") -> None:
    if actual != expected:
        raise CheckFailed(f"{label}: expected {expected!r}, got {actual!r}")


def assert_count(df: DataFrame, expected: int, label: str = "count") -> None:
    assert_equal(df.count(), expected, label)


def assert_close(actual: float, expected: float, tol: float = 1e-6, label: str = "value") -> None:
    if abs(actual - expected) > tol:
        raise CheckFailed(f"{label}: expected {expected} +/- {tol}, got {actual}")


def assert_in_plan(df: DataFrame, needle: str, present: bool = True) -> None:
    """Assert a physical-plan operator is (or is not) used, e.g. 'BroadcastHashJoin'."""
    plan = df._jdf.queryExecution().executedPlan().toString()
    found = needle.lower() in plan.lower()
    if found != present:
        want = "expected" if present else "did NOT expect"
        raise CheckFailed(f"{want} '{needle}' in the physical plan. Plan was:\n{plan}")


def check(name: str, fn, *args, **kwargs):
    """Run one graded task: prints PASS / FAIL / ERR / not-attempted and keeps going."""
    task(name)(fn)(*args, **kwargs)


def header(title: str) -> None:
    print(f"\n{title}\n{'-' * len(title)}")


def task(name: str):
    """Decorator: run a task's check, print PASS/FAIL, never abort the whole file."""

    def wrap(fn):
        def inner(*a, **kw):
            try:
                fn(*a, **kw)
            except NotImplementedError:
                print(f"  ..  {name}  (not attempted)")
            except CheckFailed as exc:
                print(f"  FAIL {name}\n       {exc}")
            except Exception as exc:  # noqa: BLE001 - surface any error, keep going
                print(f"  ERR  {name}\n       {type(exc).__name__}: {exc}")
            else:
                print(f"  PASS {name}")

        return inner

    return wrap
