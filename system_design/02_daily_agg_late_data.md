# Design 2 — Daily aggregates with late data, backfills and restatement (Day 26)

> **The prompt.** "Build the daily revenue and engagement metrics that the CFO's dashboard and the
> exec scorecard read. Events arrive from mobile apps and can be up to 7 days late. Numbers must never
> silently change after they're published, but they must eventually be correct. 2 TB of events a day."

This question is really about **correctness under lateness** and **restatement policy**. The
distributed-computing part is the easy half.

---

## 1. Clarify

- What's the grain? (day × country × product_category × channel — confirm, don't assume.)
- What's the freshness SLA vs the *accuracy* SLA? These are different: "T+1 by 07:00, ±2% " and
  "final and audited by T+8".
- Is restatement allowed at all? For finance the answer is often "the published number is frozen; changes
  appear as an adjustment in the current period." That single answer changes the whole design.
- How late is late, really? Get the distribution: if p99 lateness is 6 hours and p99.9 is 7 days, you
  design for 6 hours and handle the tail as an exception.
- Are events uniquely identifiable? (Need an `event_id` for dedup, and a distinction between
  **event time** and **ingest time**.)

## 2. The core principle

**Partition by event date, not ingest date, and recompute a rolling window.**

Every event carries `event_ts` (when it happened) and `ingest_ts` (when we got it). Bronze is partitioned
by `ingest_date` (append-only, cheap, immutable). Silver and gold are partitioned by `event_date`. Each
nightly run recomputes gold for a **rolling window of the last N days** (N = the lateness SLA, say 7), not
just yesterday, by re-reading silver for those event dates.

Because each gold partition is written with a full partition overwrite from a deterministic input, the job
is idempotent and any partition can be recomputed at any time.

```
events (bronze, ingest_date)                       one append per batch, never mutated
   │  dedup on event_id, parse, assign event_date
   ▼
events_clean (silver, event_date)                  MERGE / partition overwrite for the touched dates
   │  aggregate
   ▼
daily_metrics (gold, event_date)                   overwrite exactly the recomputed date partitions
   │
   ▼
daily_metrics_published (frozen snapshots + adjustments)
```

## 3. Which dates does tonight's run touch?

Don't blindly recompute 7 days — recompute only the event dates that actually received new data:

```sql
SELECT DISTINCT event_date
FROM events_bronze
WHERE ingest_date = '{{ ds }}'          -- only today's arrivals
```

Typically that's 1 date plus a handful of stragglers, so you pay for ~1.2 days of compute, not 7. This is
the answer that separates people who've run this from people who've read about it.

## 4. The restatement policy (the actual interview question)

Three options; name all three, then pick and defend:

| Option | How | When it's right |
|---|---|---|
| **Restate in place** | Overwrite the gold partition; dashboard silently shows the new number | Internal ops metrics where "latest truth" wins |
| **Freeze + adjust** | Publish a snapshot at T+1 and never change it; late data lands as an adjustment row in the *current* period | Finance, regulatory reporting, anything audited |
| **Versioned publication** | Every gold partition has a `version`/`as_of` and consumers pick "as of" semantics | Dashboards that must reproduce what was shown last Tuesday |

**Recommendation for a CFO dashboard: freeze + adjust, with a versioned gold table underneath.** Concretely:
`daily_metrics` (mutable, always the best current truth, versioned by the table format's snapshots) and
`daily_metrics_published` (immutable, one row per (event_date, published_as_of)). The dashboard reads
published; an analyst comparing to the restated number can diff the two, and the delta *is* the adjustment.
Time travel on the underlying table makes "what did we publish on March 3rd" answerable without a separate
archive.

## 5. Deduplication

Events are at-least-once from the mobile SDK and the queue, so duplicates are certain.

```python
w = Window.partitionBy("event_id").orderBy(F.col("ingest_ts").desc(), F.col("_source_file").asc())
clean = raw.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
```

The subtlety: a duplicate can arrive **days after** the original, so dedup can't be scoped to one batch.
Options: (a) dedup within the rolling window when recomputing silver for those event dates — correct and
simple, and it's already the pattern; (b) keep a compacted `seen_event_ids` table keyed by event_date for
O(1) anti-join; (c) MERGE into silver on `event_id` so a re-arriving duplicate is a no-op. (c) is cleanest
if the table format supports it, (a) is the zero-infrastructure answer.

## 6. Handling the very late tail (> 7 days)

Don't extend the window to 30 days — you'd 30× the recompute cost for 0.01% of rows. Instead: route events
older than the window to a `late_arrivals` table, alert on volume, and fold them in via a monthly
reconciliation job that emits explicit adjustments. Business gets a documented answer ("events later than
7 days appear as a next-period adjustment") instead of a silently wrong number.

## 7. Backfill

Same job, parameterised by an event-date range, with:
- a **concurrency limit** so the backfill can't starve the daily run (Airflow pool, or `max_active_runs`);
- **partition-level idempotency** so it can be resumed after a failure at any point;
- writing to a shadow table for very large restatements, then an atomic swap, so consumers never read
  half-restated history;
- a row-count and key-measure comparison against the previous version before the swap.

## 8. Making the numbers defensible

- **Reconciliation**: gold revenue must tie to the order system's own totals within a defined tolerance,
  checked daily and published as a metric.
- **Deterministic logic**: no `current_timestamp()` in business rules, no `first()` without ordering,
  no floating-point summation order dependence for money — use `DECIMAL(18,2)`, not `double`. (Say this;
  money in `double` is a genuine production bug.)
- **Lineage + a metric definition layer** so "revenue" has exactly one definition. Two dashboards computing
  revenue two ways is the most common cause of "the data team's numbers are wrong."
- **DQ gates before publication**: row count vs baseline, no NULL grain columns, no duplicate grain keys,
  revenue within ±X% of a naive independent recomputation.

## 9. Scale & cost notes

- 2 TB/day of events: partition silver by `event_date`, cluster by the highest-selectivity dimension,
  and pre-aggregate to the dashboard grain — the dashboard should never scan raw events.
- Use `GROUPING SETS` to produce all rollup levels in one shuffle instead of one job per level.
- `approx_count_distinct` for unique-user counts, and store the **HLL sketches** per day so weekly/monthly
  uniques can be computed by merging sketches instead of rescanning the events. This is the trick to have
  ready — exact distinct users over a month is what turns a 10-minute job into a 3-hour one.

## 10. Trade-offs / at 10×

- Rolling recompute costs more than pure incremental, and I'd defend it: correctness and idempotency for
  ~20% extra compute is a good trade until the data gets big enough that it isn't.
- At 20 TB/day I'd move to incremental aggregation with mergeable partial aggregates (sums, counts,
  sketches) stored per (event_date, ingest_batch), so late data merges into the aggregate without rescanning
  the day — at the cost of a much more complex and harder-to-audit pipeline.

## What the interviewer is scoring

You separated **event time from ingest time** in the first two minutes · you partition by event date and
recompute only touched partitions · you named a restatement policy and defended it · dedup handles
cross-batch duplicates · backfill uses the same code path · you mentioned decimal-vs-double and metric
definitions unprompted · you costed the "just widen the window" idea and rejected it with a number.
