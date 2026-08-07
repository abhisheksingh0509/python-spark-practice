# Design 4 — Orchestration, backfills, SLAs and running it at 3 a.m. (Day 28)

> **The prompt.** "You own 300 pipelines with 4 000 daily task runs. Walk me through how they're
> orchestrated, how you backfill two years of history, how you know something is wrong before the
> business does, and what happens when you get paged at 3 a.m."

Ops is where 10 years of experience shows and where junior candidates have nothing to say. Have
opinions here.

---

## 1. Orchestration principles

**Tasks are idempotent and parameterised by logical date.** Airflow's `logical_date`/`data_interval`
is the contract: a task run for 2026-01-05 always produces exactly the same output for 2026-01-05,
regardless of when it runs. Never use `datetime.now()` inside a task — that single rule is what makes
backfills, retries and catch-up work.

**Orchestrator schedules; it does not compute.** The DAG submits Spark jobs and waits. No pandas in the
scheduler, no data flowing through XComs. The orchestrator is a fragile, shared, stateful component —
keep it thin.

**DAGs are generated from metadata, not hand-written.** 300 pipelines means a registry (table/YAML per
dataset: source, schedule, dependencies, owner, SLA, DQ rules) and a factory that emits DAGs. Hand-written
DAGs at this scale guarantee drift and copy-paste bugs.

**Dependencies are on data, not on time.** A downstream job should wait for "the upstream *partition* is
published", not "it's 03:00 and upstream usually finishes by 02:45". Implement with a dataset/asset-aware
scheduler (Airflow Datasets, Dagster assets) or a partition-completion sensor reading a manifest table.
Time-based coupling is the #1 cause of silent half-empty downstream tables.

**Blast radius.** One DAG per source/domain, not one mega-DAG. A failure in a vendor feed must not block
the finance mart.

## 2. Structure of a typical pipeline DAG

```
wait_for_source_partition ──▶ ingest_to_bronze ──▶ dq_gate_bronze ──▶ build_silver
                                                                          │
                                                                    dq_gate_silver
                                                                          │
                                                       ┌──────────────────┼──────────────────┐
                                                  build_gold_a      build_gold_b      publish_metrics
                                                                          │
                                                                    publish_manifest  (marks partition ready)
```

- `dq_gate_*` are *blocking* tasks: structural failures stop publication.
- `publish_manifest` writes the row that downstream sensors watch — publication is an explicit event.
- Retries: 2–3 with exponential backoff for transient (cluster acquisition, S3 throttling); **0 retries**
  for DQ failures, because retrying a data problem just wastes 40 minutes and delays the page.

## 3. Backfilling two years

The plan you should describe:

1. **Never backfill through the daily DAG unthrottled.** `max_active_runs`, an Airflow **pool** with a
   fixed slot count, and a separate cluster so production isn't starved.
2. **Chunk by natural partition** (day or week) so it's resumable and progress is visible.
3. **Order matters**: newest-first if the business needs recent history usable immediately; oldest-first if
   downstream aggregates must be built in order. State which and why.
4. **Write to a shadow table**, validate (row counts per partition vs source, key measures vs the existing
   table, spot-check known dates), then **atomically swap** or repoint the view. Users never see a
   half-backfilled table.
5. **Watch for logic drift**: two-year-old data may not satisfy today's schema or business rules. Decide
   explicitly whether you apply today's logic to old data (restatement) or preserve historical semantics.
6. **Cost-gate it**: estimate core-hours before launching. A 2-year backfill of a job that costs $180/night
   is $130 k if you do it naively; chunking + spot + off-peak scheduling changes the number materially.
7. **Idempotency is what makes all of this safe** — if a chunk fails at 60%, you rerun that chunk, full stop.

## 4. SLAs and monitoring — four layers

| Layer | Question it answers | Examples |
|---|---|---|
| **Infrastructure** | Is the platform up? | cluster acquisition failures, S3 5xx, driver OOM rate |
| **Pipeline** | Did the job run? | task success/failure, duration vs baseline (alert at p95 × 1.5), SLA miss |
| **Data quality** | Is the output right? | row count vs rolling baseline, PK uniqueness, null rate, orphan rate, reconciliation drift |
| **Business** | Do the numbers make sense? | revenue vs same-day-last-week ±X%, active users within band |

Alert on **freshness and volume** even when the job succeeded — the most dangerous failure is a green DAG
that produced a table with 3% of the usual rows. A "job succeeded" signal is not a "data is correct" signal,
and saying that sentence out loud is worth a lot in this interview.

## 5. Paging policy

- Page **only** on things that need a human before business hours: SLA-critical pipeline failures, DQ gate
  blocks on tier-1 datasets, platform-wide outages.
- Everything else is a ticket in the morning. Alert fatigue is a real production risk — if the on-call gets
  30 pages a night, they stop reading them, and that's how the one that mattered gets missed.
- Tier your datasets (tier 1 = exec/finance/regulatory, tier 2 = team dashboards, tier 3 = exploratory) and
  attach paging policy, SLA and owner to the tier. Not everything can be tier 1.

## 6. The 3 a.m. runbook

Every tier-1 pipeline has a runbook with, in order:

1. **What broke** — link to the failed task, the Spark UI/History Server, and the log location.
2. **Blast radius** — which downstream datasets and dashboards are affected (from lineage), and who to tell.
3. **Is it safe to retry?** — yes if idempotent and the failure was transient; the runbook says so explicitly
   so on-call doesn't have to reason about it at 3 a.m.
4. **Mitigation** — the "make the business whole" step: re-run, or publish yesterday's data with a staleness
   banner, or hold publication.
5. **Escalation** — dataset owner, then platform on-call, with a time limit.
6. **Do not** attempt a root-cause fix at 3 a.m. Mitigate, then write it up.

Then: a blameless postmortem with a **systemic** action item — not "be more careful" but a DQ check, a
contract, an assertion, or an alert that would have caught it earlier. The signal of seniority is that
your incidents produce guardrails.

## 7. Lineage, ownership, discoverability

- Column-level lineage (OpenLineage/Marquez, Unity Catalog, DataHub) so "what breaks if I change this
  column" and "where did this number come from" are answerable in seconds, not a Slack archaeology session.
- Every dataset has a named owning **team** (not person), a description, an SLA and a tier — enforced at
  registration time, so an undocumented table can't reach production.
- Deprecation process: mark, notify consumers found via lineage/query logs, wait a defined window, then drop.

## 8. Testing and CI for pipelines

- Unit tests on pure transform functions (fixtures with the edge cases baked in).
- Integration test on a fixture dataset in CI for every PR.
- **Contract/schema check in CI** on the producer side so a breaking change fails a build, not a dashboard.
- A staging environment reading a sample of production data, with the DQ suite running against it.
- Deploy pipelines like code: version-controlled, reviewed, promoted through environments. "We edit the
  notebook in production" is the answer that ends interviews.

## 9. Trade-offs worth naming

- Data-aware dependencies are strictly better than time-based, but cost real complexity to set up; on a
  small platform, time + a sensor is a defensible interim.
- Blocking DQ gates trade availability for correctness. That's the right trade for finance and the wrong
  one for an exploratory feature table — so make it configurable per tier, not global.
- Metadata-driven DAG generation is powerful and makes debugging harder (the DAG isn't in a file you can
  read). Mitigate with a rendered-DAG artifact and good logging.

## What the interviewer is scoring

Idempotency and `logical_date` as the foundation · data-aware over time-based dependencies · backfill via
shadow table + atomic swap, throttled and cost-estimated · monitoring separated into pipeline health vs
data quality, and the "green DAG, empty table" insight · tiering and alert fatigue · runbooks and blameless
postmortems with systemic fixes · pipelines treated as software with CI.
