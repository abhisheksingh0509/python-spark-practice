# Design 3 — 10 TB/day join + dedup at scale, and the cost conversation (Day 27)

> **The prompt.** "Every night we join 10 TB of clickstream events to a 2 TB user profile table and a
> 400 GB product catalogue, deduplicate, and produce an enriched table for the ML feature pipeline.
> It currently takes 9 hours on a 400-core cluster and misses its SLA. Make it work in under 2 hours,
> and tell me what it costs."

This is the pure-Spark-engineering design question. The framework is: **read less → shuffle less →
balance → compute cheaper → only then, more hardware.**

---

## 1. Clarify

- Is the 10 TB *new* every night, or is it a full re-read of history? (Overwhelmingly the most valuable
  question — if we're re-reading 10 TB to enrich 400 GB of new events, the fix is one line of scope change.)
- Do we need all columns? Clickstream tables are typically 200 columns wide and the feature pipeline uses 15.
- Is the join key skewed? (In clickstream: yes — guest/anonymous users, bots, one whale tenant.)
- Is the profile table mutable (SCD2, needs as-of join) or current-state only?
- What's the output grain, and is dedup on event id or on a business key?
- Hard SLA at what time, and what's the cost ceiling? Is spot acceptable?

Assume answers: 10 TB is one day of new events, 200 columns of which 18 are needed, the join key is
`user_id` with a large anonymous bucket, the profile table is current-state, dedup is on `event_id`.

## 2. Where the 9 hours goes (diagnose before designing)

From the Spark UI, expect to find some combination of:

| Symptom | Cause | Fix |
|---|---|---|
| Scan reads 10 TB, output is 600 GB | no column pruning, `SELECT *` into a UDF | project to 18 columns at the scan |
| Stage 4 shuffles 12 TB | joining before filtering/deduping | dedup and filter first |
| 199/200 tasks fast, one runs 3 h | skew on anonymous `user_id` | isolate + salt, or route separately |
| 800 GB spill | 200 shuffle partitions for 12 TB = 60 GB/task | 60 000+ partitions, or reduce the data |
| 40 min before the first task | listing 2 M small files on S3 | compact; use a table format's metadata |
| Sort-merge join on a 400 GB catalogue | not broadcastable as-is | prune it to 4 GB, then broadcast |

## 3. The redesign

**Step 1 — Read less (biggest win, usually 3–5×).**
- Project to the 18 needed columns at the scan (verify `ReadSchema` in `explain`).
- Partition prune to the target date(s).
- Prune the profile table to the ~12 feature columns and only *active* users → 2 TB becomes maybe 60 GB.
- Prune the catalogue to the columns needed → 400 GB becomes ~3 GB → **broadcastable**.
- Fix the small-file problem at the source so file listing isn't 40 minutes.

**Step 2 — Dedup before the join, not after.**
Deduping 10 TB down to (say) 7 TB before shuffling into a join removes 3 TB from every subsequent stage.
Dedup with a windowed `row_number` over `event_id` with a deterministic tiebreaker. If `event_id` is
skew-free (it should be — it's a uuid), this shuffle is well-balanced and cheap relative to the join.

**Step 3 — Shuffle less.**
- Catalogue: broadcast (3 GB — raise `autoBroadcastJoinThreshold` deliberately, and size the driver for it;
  or if 3 GB is too much for the driver, bucket it).
- Profile: at 60 GB after pruning, either broadcast if the cluster can take it, or sort-merge join.
  If this join runs every night on a stable key, **bucket both tables by `user_id` into the same number of
  buckets** — the shuffle disappears entirely on subsequent runs. That's the highest-leverage structural
  change available here.
- Order the joins so the most selective one runs first.

**Step 4 — Balance.**
- `spark.sql.shuffle.partitions` sized for ~150 MB/partition: 7 TB shuffle → ~48 000 partitions, rounded to
  a multiple of total cores. AQE coalescing on so over-provisioning is safe.
- Skew: the anonymous bucket. Best fix is semantic — anonymous events have no profile to join to, so
  `filter(user_id != 'ANONYMOUS')` → join → `unionByName` the anonymous rows back with NULL profile columns.
  That's zero shuffle for 30% of the data and it removes the skew entirely. Fall back to AQE skew join +
  targeted salting of the residual hot keys.

**Step 5 — Compute cheaper.**
- No Python UDFs in the hot path; if custom logic is unavoidable, a pandas/Arrow UDF or Scala UDF.
- Avoid a `distinct` after the join that's compensating for a fan-out — assert the profile table is unique
  on `user_id` *before* joining instead.
- Write output as zstd Parquet, partitioned by date, `repartition(date)` + `maxRecordsPerFile`, clustered on
  `user_id` since the feature pipeline filters on it.

**Step 6 — Only now, hardware.** With the above, the same 400 cores should land well inside 2 hours. If not,
scale out — but with the knowledge that every core-hour is now doing necessary work.

## 4. Expected result and how you'd prove it

| Metric | Before | Target |
|---|---|---|
| Wall clock | 9 h | < 2 h |
| Bytes read | 12.4 TB | ~1.1 TB |
| Bytes shuffled | 12 TB | ~1.5 TB (or ~0 with bucketing) |
| Max/median task | 90× | < 3× |
| Spill | 800 GB | ~0 |
| Executor-core-hours | 3 600 | ~600 |

Quote **core-hours**, not just wall clock — that's the cost number and it's the one that proves you didn't
just add machines.

## 5. The cost conversation

- 3 600 core-hours → ~450 instance-hours on 8-core nodes. At ~$0.40/hr on-demand ≈ **$180/night ≈ $65 k/yr**
  for one job. After the redesign: ~$30/night ≈ **$11 k/yr**.
- Add **spot/preemptible executors** (on-demand driver): another 60–70% off → ~$4 k/yr. Batch is
  retry-tolerant, and with partition-level idempotency a preempted executor costs a retry, not a rerun.
- Storage: the enriched output at 600 GB/day × 365 = 220 TB/yr ≈ $5 k/yr on S3 standard; lifecycle to
  infrequent access after 90 days cuts that ~40%.
- The lever nobody thinks of: does the ML pipeline need **all** 10 TB enriched, or the last 30 days plus a
  sample of history? Scoping the output is often a bigger saving than any Spark tuning.

## 6. Hard parts you should raise unprompted

- **Bucketing has a maintenance cost**: both tables must be written bucketed with the same bucket count by
  Spark, and appends add files per bucket that need compaction. It's a commitment, not a config flag.
- **Broadcasting 3 GB** requires driver memory sizing and will fail loudly if the estimate drifts — add a
  size assertion before the broadcast so it fails fast with a clear message rather than as a driver OOM.
- **Determinism**: the dedup tiebreaker must be stable or the ML features change between runs and model
  training becomes irreproducible.
- **Backpressure on the SLA**: if the input doubles on Black Friday, does the job still fit? Design for
  the peak day, and have the autoscaling/partition sizing be a function of input size rather than a constant.

## 7. At 10×

At 100 TB/day the shuffle itself becomes the constraint. Options: pre-partition (bucket) everything so the
big joins are shuffle-free; push the enrichment upstream so events are enriched once at ingest rather than
re-joined nightly; or move to incremental enrichment where only new events are processed and the output is
appended — which requires the profile join to tolerate profile changes not being retroactively applied
(a real trade-off to state explicitly).

## What the interviewer is scoring

You diagnosed from evidence before proposing fixes · you attacked read volume before shuffle and shuffle
before hardware · you found the semantic fix for skew (route anonymous separately) rather than reaching
straight for salting · you know bucketing's cost, not just its benefit · you quoted core-hours and dollars ·
you asked whether the 10 TB re-read was even necessary.
