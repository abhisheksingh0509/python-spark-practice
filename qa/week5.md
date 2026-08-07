# Week 5 — System design, ecosystem, mock round

Days 25–28 are the written case studies in `system_design/`. This file holds the framework you
use to attack any of them, plus Day 29 (ecosystem tidbits) and Day 30 (the mock round).

---

## The design framework (use this on every design question)

Spend the first 5 minutes here. Interviewers fail candidates who start drawing boxes immediately.

1. **Clarify scope & scale.** Volume/day, growth, number of sources, row width, retention, grain.
   Latency: is this truly batch (hourly/daily) or is someone going to say "near real-time" at minute 20?
   Consumers: BI, ML features, reverse ETL, regulators?
2. **State the SLAs explicitly.** Freshness (data available by 06:00), completeness (99.9% of events
   within 3 days), correctness (reconciles to source ±0.01%), availability, and cost ceiling.
3. **Draw the layers.** Source → ingest → raw/bronze → cleansed/silver → curated/gold → serving.
   Say what's immutable and what's mutable, and where the replay boundary is.
4. **Pick storage & format** and justify: object store + Parquet + a table format; partitioning scheme;
   file sizes; compaction strategy.
5. **Pick compute** and justify: Spark on ephemeral job clusters vs a warehouse; sizing; autoscaling.
6. **Handle the hard parts explicitly** — this is where the interview is won:
   late data, duplicates/idempotency, schema evolution, skew, backfills, deletes/GDPR, PII.
7. **Orchestration & ops**: dependencies, retries, backfill strategy, SLA alerts, data quality gates,
   lineage, on-call runbook.
8. **Cost**: the dominant term, and two concrete levers you'd pull.
9. **Trade-offs & what you'd do differently at 10×.** Always close with this.

Sentence to have ready: *"Before I design, let me state the three things that will drive every
decision: volume is X/day, freshness SLA is Y, and the data is mutable/immutable — is that right?"*

---

# Day 29 — Ecosystem tidbits

### Q1. YARN vs Kubernetes for Spark — what actually differs?
**Expected answer.** YARN: mature, HDFS-local, queue-based multi-tenancy with capacity/fair schedulers,
external shuffle service built in — the Hadoop-estate default. Kubernetes: containerised (your deps travel
in the image, no cluster-wide Python version fights), better isolation, cloud-native autoscaling, but you
must solve shuffle (shuffle tracking, or remote shuffle services like Celeborn/Uniffle) and dynamic
allocation is newer. Most greenfield goes K8s or a managed service; most large existing estates are still
YARN. The honest framing: the scheduler matters less than storage layout and job design.

### Q2. EMR vs Databricks vs Glue vs Dataproc — how do you choose?
**Expected answer.** **Glue**: serverless, cheapest to operate for simple ETL, but less control, older Spark
versions, weaker for heavy tuning. **EMR/Dataproc**: full control, cheapest at scale (especially with spot),
you own the ops. **Databricks**: best developer experience, Photon (vectorised C++ engine) and Delta
optimisations that are real, Unity Catalog governance, notebooks + jobs + SQL warehouses in one — costs a
premium (DBUs on top of compute). Decision drivers: team size and ops appetite, existing cloud commitment,
how much tuning the workload needs, governance requirements.

### Q3. When should a workload NOT be Spark?
**Expected answer.** When it fits on one machine — up to a few hundred GB, DuckDB/Polars will beat a Spark
cluster on both latency and cost, with none of the distributed overhead. When it's a low-latency
point-lookup (that's a KV store). When it's a small-file, high-frequency streaming ingest (Flink or a
managed service may fit better). When the query is interactive BI on curated data (a warehouse or Trino).
Being willing to say "this doesn't need Spark" is a senior signal.

### Q4. Batch vs streaming vs micro-batch — how do you decide, and what's the cost of streaming?
**Expected answer.** Decide on the **business** freshness requirement, not the technology fashion: if a
decision is made once a day, a daily batch is correct and 5× cheaper. Streaming costs: always-on compute,
state stores and their checkpoints, out-of-order/watermark handling, harder testing and backfills, and
small-file generation that needs constant compaction. The middle ground — Structured Streaming with a
`Trigger.AvailableNow`/hourly micro-batch over the same code path — gets most of the freshness at batch-like
cost, and shares code between the streaming and backfill paths. That's usually the answer I'd argue for.

### Q5. Lambda vs Kappa architecture — still relevant?
**Expected answer.** Lambda = separate batch and speed layers merged at serving; the cost is maintaining
two implementations of the same business logic, which drift. Kappa = one streaming pipeline, reprocess by
replaying the log. In practice the modern lakehouse answer is neither purist: one code path (Spark
DataFrame transforms) run in both incremental and full-recompute modes over an immutable bronze layer,
which gives Kappa's single-logic property with batch's replay simplicity.

### Q6. How do you handle PII and GDPR "right to be forgotten" in a lake?
**Expected answer.** Minimise (don't land what you don't need), classify and tag columns, tokenise or hash
direct identifiers at ingest with the key in a separate vault, encrypt at rest and in transit, and control
access with column/row-level policies (Unity Catalog, Lake Formation, Ranger). For deletion: you need a
table format that supports `DELETE` (Delta/Iceberg) plus `VACUUM`/`expire_snapshots` to physically remove
the files — and you must remember that time travel and backups retain the data until they expire, so the
retention policy is part of the compliance answer. Keep a deletion-request log and prove completion.

### Q7. What does data governance mean in practice on a lakehouse?
**Expected answer.** Four concrete things: (1) a **catalog** as the single source of truth for tables,
schemas, owners, and descriptions; (2) **access control** at catalog/schema/table/column/row level, granted
to groups not people; (3) **lineage** — column-level where possible — so you can answer "what breaks if I
change this" and "where did this number come from"; (4) **quality & contracts** — SLAs, DQ results, and
ownership visible next to the data. Tools change (Unity Catalog, Glue Catalog + Lake Formation, OpenMetadata,
DataHub); the four capabilities don't.

### Q8. Where does the money actually go in a big data platform, and what are the top cost levers?
**Expected answer.** Compute dominates (usually 60–80%), then storage, then egress/requests. Levers ranked:
(1) don't read what you don't need — partitioning, clustering, column pruning: often a 5–10× win;
(2) right-size and use ephemeral job clusters with **spot/preemptible** for fault-tolerant batch (50–80%
off) with on-demand drivers; (3) kill zombie jobs and tables nobody queries — audit access logs, it's
routinely 20% of spend; (4) storage lifecycle policies (hot → infrequent → glacier, expire old snapshots
and time-travel history); (5) file sizing (small files inflate request counts and runtime); (6) schedule
smoothing to avoid a 03:00 stampede that forces peak capacity. Quote cost as **executor-core-seconds per
run and $/TB processed** — those are the numbers a platform owner cares about.

---

# Day 30 — Mock round

Run this end-to-end, timed, out loud. 90 minutes total.

### Block 1 — Coding (25 min)
> Given `orders` and `order_items`, produce, per customer per month: revenue, order count, average
> basket size, and the customer's rank by revenue within their country. Exclude cancelled and returned
> orders, deduplicate orders on `order_id` keeping the latest `updated_at`, and handle NULL amounts as
> zero. Write it in PySpark, then again in pure SQL. State your assumptions before you type.

Grading yourself: did you dedup *before* aggregating? Did you push filters before the join? Did you say
out loud that the dimension join could multiply rows and how you'd guard it? Did you avoid a window with
no `PARTITION BY`?

### Block 2 — Spark deep dive (20 min)
> Your job's stage 7 takes 40 of the 52 minutes. 199 of 200 tasks finish in 8 seconds. Walk me through
> your diagnosis and every fix you'd consider, in priority order.

Then: *"Now assume the small side is 4 GB so you can't broadcast it. What changes?"*
(Answer: reduce it first; if still large — bucketing on both sides if the join repeats, AQE skew join,
targeted salting of the known hot keys, and check whether the hot key is a sentinel that shouldn't be
joined at all.)

### Block 3 — SQL (15 min)
> Find customers whose spend in the last 30 days dropped more than 50% versus the previous 30 days,
> only counting customers with at least 5 orders in the earlier window. Then: find each customer's
> longest streak of consecutive weeks with at least one order.

### Block 4 — System design (25 min)
Pick one you haven't rehearsed today from `system_design/`. Timebox: 5 min clarifying, 10 min design,
10 min hard parts + trade-offs.

### Block 5 — Behavioural, STAR (15 min)
Have these five stories written out and rehearsed to 2 minutes each. With 10 years of experience,
vagueness here is what costs offers — every story needs a **number** in the Result.

1. **A performance win.** (Use your Day 18 tuning story — runtime, cost, and the guard you added.)
2. **A production data incident.** What broke, how you detected it (or why you didn't), the immediate
   mitigation, the root cause, and the systemic fix so it can't recur. Own the miss.
3. **A design decision you argued for and the trade-off you accepted.** e.g. choosing daily batch over
   streaming against pressure, and the cost/complexity numbers you used to win the argument.
4. **A time you disagreed with a stakeholder or a senior engineer.** How you separated the data from the
   opinion, and what you did when the decision went against you.
5. **Mentoring / scaling yourself.** A standard, framework, or review practice you introduced that made
   other people's pipelines better — with evidence of adoption.

Also prepare answers for: *"What's the hardest data problem you've solved?"*, *"Tell me about a pipeline
you'd rebuild differently today"*, and *"How do you keep up now that AI writes a lot of the code?"* —
for the last one, the good answer is about judgment: reviewing generated code for the failure modes in
this repo (skew, idempotency, null semantics, silent data loss), owning correctness and cost, and
designing systems that don't have a single obviously-correct implementation.

### Questions to ask them
Grain and volume of their largest table; how they handle backfills; what their data quality gate looks
like; who gets paged when a pipeline fails; batch vs streaming split and why; how they measure pipeline
cost. These signal seniority better than anything you say about yourself.
