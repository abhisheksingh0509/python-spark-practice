"""Day 22 — solutions."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F  # noqa: E402

import exercises.day22_data_quality as ex  # noqa: E402


def annotate(df, rules):
    # One array built in a single pass over the row -- not one filter per rule, which would
    # scan the data len(rules) times.
    flags = [F.when(~F.expr(pred), F.lit(name)) for name, pred in rules.items()]
    return (df
            .withColumn("violations", F.array_compact(F.array(*flags)))
            .withColumn("is_valid", F.size("violations") == 0))


def split_quarantine(annotated):
    clean = annotated.filter("is_valid")
    # Quarantine keeps the RAW payload plus the reason, so the row can be reproduced, fixed and
    # replayed without going back to the source system.
    bad = annotated.filter("NOT is_valid")
    return clean, bad


def rule_summary(annotated, rules):
    # explode the violations once, count per rule, then fill in the rules with zero hits so the
    # dashboard has a stable set of series.
    counts = dict(
        (r["rule"], r["n"]) for r in
        annotated.select(F.explode("violations").alias("rule"))
        .groupBy("rule").agg(F.count(F.lit(1)).alias("n")).collect()
    )
    return {name: int(counts.get(name, 0)) for name in rules}


def schema_diff(actual, expected):
    return {
        "added": sorted(set(actual) - set(expected)),
        "removed": sorted(set(expected) - set(actual)),
        "changed": sorted(f"{c}: {expected[c]} -> {actual[c]}"
                          for c in set(actual) & set(expected) if actual[c] != expected[c]),
    }


def gate_decision(total_rows, rejected_rows, schema_breaking, max_reject_rate=0.01):
    if schema_breaking or total_rows == 0:
        return "fail"                       # structural: publishing wrong beats publishing late
    if rejected_rows / total_rows > max_reject_rate:
        return "fail"                       # too widespread to be a row-local problem
    if rejected_rows > 0:
        return "quarantine"
    return "pass"


ex.annotate = annotate
ex.split_quarantine = split_quarantine
ex.rule_summary = rule_summary
ex.schema_diff = schema_diff
ex.gate_decision = gate_decision

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * Rules as CONFIG (name -> Column) instead of a 300-line if/elif is what makes a DQ framework
    reusable across 300 tables. Same pattern as Day 3's rules registry.
  * The three outcomes are a POLICY decision, not a technical one: fail fast on structural
    problems, quarantine bounded row-local ones, and define the reject rate at which
    quarantine escalates to failure. Agree it with the data owner, then encode it.
  * "An empty batch is a failure, not a success" -- a green DAG that published a table with 0
    rows is the most expensive kind of silent incident.
  * Additive schema changes are safe but must still be REPORTED, with the batch id. Otherwise
    nobody can later answer "when did this column start being populated", and every backfill
    boundary becomes a mystery.
  * Never silently drop a row. Every row is either published or quarantined with a reason, and
    the two counts reconcile to the input. That single invariant prevents most data incidents.
""")
