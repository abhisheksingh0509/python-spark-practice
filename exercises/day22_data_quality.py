"""Day 22 — Data quality gates, schema contracts, quarantine.

Run:  python exercises/day22_data_quality.py

The deliverable of a senior data engineer is not a table; it is a table you can trust. Today you
build the gate: config-driven rules, a quarantine split that never silently drops a row, and a
schema contract check that fails a load instead of a dashboard.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, functions as F  # noqa: E402

from src.asserts import assert_equal, check, header  # noqa: E402
from src.spark_utils import get_spark, load  # noqa: E402

# Config-driven rules: name -> a SQL predicate that is TRUE when the row is VALID.
# They are strings, not Column objects, for two reasons: a Column needs a live JVM (so a
# module-level Column blows up at import), and strings are what you would actually load from
# YAML or a rules table in a metadata-driven pipeline.
RULES: dict[str, str] = {
    "customer_id_present": "customer_id IS NOT NULL",
    "amount_present": "amount IS NOT NULL",
    "amount_non_negative": "coalesce(amount, 0) >= 0",
    "status_known": "status IN ('COMPLETED', 'CANCELLED', 'RETURNED')",
}

EXPECTED_SCHEMA = {
    "order_id": "string", "customer_id": "string", "order_ts": "timestamp",
    "status": "string", "channel": "string", "amount": "double",
    "ingest_date": "date", "updated_at": "timestamp", "order_date": "date",
}


def annotate(df: DataFrame, rules: dict[str, str]) -> DataFrame:
    """Task 1. Add a `violations` array<string> column listing the rules each row FAILS
    (empty array when the row is clean), plus a boolean `is_valid`.

    TODO: F.expr(predicate) turns each rule string into a Column. Build an array of
    when(NOT rule, lit(name)) and drop the nulls (array_compact). Rule ORDER must follow
    `rules`' insertion order.
    """
    raise NotImplementedError


def split_quarantine(annotated: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Task 2. Return (clean, quarantined). Nothing may be lost: the two counts must sum to the
    input count.

    The quarantine frame must keep every original column plus `violations` — you need the raw
    payload and the reason to reproduce, fix, and replay without going back to the source.
    TODO
    """
    raise NotImplementedError


def rule_summary(annotated: DataFrame, rules: dict[str, str]) -> dict[str, int]:
    """Task 3. Return {rule_name: number_of_rows_violating_it} for every rule, including zeros.

    TODO: this is the metric you put on a dashboard. A step change in one rule's count is the
    earliest warning that an upstream system changed.
    """
    raise NotImplementedError


def schema_diff(actual: dict[str, str], expected: dict[str, str]) -> dict[str, list[str]]:
    """Task 4. Compare a schema against the contract. Return keys:
        added    (in actual, not expected)      -> additive, safe, but must be REPORTED
        removed  (in expected, not actual)      -> breaking
        changed  ("col: old -> new")            -> breaking

    All lists sorted. TODO — pure Python, no Spark.
    """
    raise NotImplementedError


def gate_decision(total_rows: int, rejected_rows: int, schema_breaking: bool,
                  max_reject_rate: float = 0.01) -> str:
    """Task 5. The policy that turns measurements into an action. Return one of:
        "fail"      structural problem — block publication
        "quarantine" row-local problems within tolerance — publish the clean rows, alert
        "pass"      nothing wrong

    Rules, in order:
      * schema_breaking or total_rows == 0            -> "fail"
      * rejected_rows / total_rows > max_reject_rate  -> "fail"   (too broken to be row-local)
      * rejected_rows > 0                             -> "quarantine"
      * otherwise                                     -> "pass"
    TODO
    """
    raise NotImplementedError


def main() -> None:
    header("Day 22 — Data quality")
    spark = get_spark("day22", shuffle_partitions=8)
    orders = load(spark, "orders")
    total = orders.count()

    state = {}

    def t1():
        ann = annotate(orders, RULES)
        state["ann"] = ann
        assert_equal("violations" in ann.columns and "is_valid" in ann.columns, True, "columns added")
        assert_equal(ann.count(), total, "annotation must not change the row count")
        assert_equal(ann.filter("is_valid AND size(violations) > 0").count(), 0, "is_valid must agree")
        assert_equal(ann.filter("NOT is_valid AND size(violations) = 0").count(), 0, "is_valid must agree")

    def t2():
        clean, bad = split_quarantine(state["ann"])
        state["clean"], state["bad"] = clean, bad
        assert_equal(clean.count() + bad.count(), total, "NOTHING may be silently dropped")
        assert_equal(clean.filter("NOT is_valid").count(), 0, "clean must contain only valid rows")
        assert_equal("violations" in bad.columns, True, "quarantine must carry the reason")
        assert_equal("order_id" in bad.columns and "amount" in bad.columns, True,
                     "quarantine must carry the raw payload")
        print(f"       {clean.count():,} clean / {bad.count():,} quarantined "
              f"({100 * bad.count() / total:.2f}% reject rate)")

    def t3():
        summary = rule_summary(state["ann"], RULES)
        assert_equal(sorted(summary), sorted(RULES), "every rule must be reported, including zeros")
        assert_equal(summary["customer_id_present"],
                     orders.filter("customer_id IS NULL").count(), "customer_id_present count")
        assert_equal(summary["amount_present"], orders.filter("amount IS NULL").count(), "amount_present count")
        assert_equal(summary["amount_non_negative"], 0, "no negative amounts in this dataset")
        print(f"       {summary}")

    def t4():
        actual = {f.name: f.dataType.simpleString() for f in orders.schema.fields}
        assert_equal(schema_diff(actual, EXPECTED_SCHEMA), {"added": [], "removed": [], "changed": []},
                     "the real schema must match the contract")
        drifted = dict(actual)
        drifted.pop("channel")
        drifted["amount"] = "string"
        drifted["new_col"] = "int"
        assert_equal(schema_diff(drifted, EXPECTED_SCHEMA),
                     {"added": ["new_col"], "removed": ["channel"], "changed": ["amount: double -> string"]})

    def t5():
        assert_equal(gate_decision(1000, 0, False), "pass")
        assert_equal(gate_decision(1000, 5, False), "quarantine")
        assert_equal(gate_decision(1000, 50, False), "fail", "5% rejects is not row-local any more")
        assert_equal(gate_decision(1000, 0, True), "fail", "schema break always blocks")
        assert_equal(gate_decision(0, 0, False), "fail", "an empty batch is a failure, not a success")
        # and the real decision for today's batch
        rejected = state["bad"].count()
        print(f"       today's batch -> {gate_decision(total, rejected, False)}")

    for name, fn in [("1. annotate with violations", t1), ("2. quarantine split", t2),
                     ("3. per-rule summary", t3), ("4. schema contract diff", t4),
                     ("5. gate decision policy", t5)]:
        check(name, fn)

    print("\nRecall: qa/week4.md Day 22 — Q1, Q2, Q4, Q8")
    spark.stop()


if __name__ == "__main__":
    main()
