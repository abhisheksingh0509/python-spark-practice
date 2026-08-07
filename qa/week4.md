# Week 4 — Data engineering patterns

---

# Day 19 — Incremental ingestion, CDC, upserts

### Q1. Full load vs incremental — how do you decide?
**Expected answer.** Full load when the source is small (a dimension of a few million rows), when there's no
reliable change marker, or when correctness matters more than cost. Incremental when volume makes a full
reload impractical and the source gives you a trustworthy watermark or a CDC feed. The honest answer adds:
incremental pipelines need a **periodic full reconciliation** (weekly/monthly) because watermarks miss
hard-deletes and out-of-order updates, and drift accumulates silently.

### Q2. What is a high-water mark and what are its failure modes?
**Expected answer.** You store the max `updated_at` (or an LSN/id) of the last successful run and next time
pull `WHERE updated_at > watermark`. Failure modes: (1) **clock skew / non-monotonic timestamps** — rows
written with an earlier timestamp after your watermark moved are lost forever; (2) **open transactions** —
a row committed after your read but with an earlier timestamp; (3) `>=` vs `>` — one duplicates the boundary,
the other drops it; (4) **hard deletes** are invisible. Mitigations: subtract a safety lap
(`watermark - 15 min`) and rely on idempotent upserts to absorb the overlap; use a monotonic source
(CDC LSN, Kafka offset) where possible; reconcile periodically.

### Q3. What does CDC give you that a watermark doesn't?
**Expected answer.** Deletes, ordering, and the before-image. A log-based CDC feed (Debezium off the
database WAL/binlog) emits `op = I/U/D` with a strictly ordered LSN, so you can apply changes exactly in
source order and handle deletes properly. Trade-offs: operational complexity, schema-change handling, and
the need to deduplicate/compact — you get many events per key and must reduce to the latest per key per
batch before merging.

### Q4. Given a CDC batch with multiple events per key, how do you apply it?
**Expected answer.** Reduce first, then merge. Rank events per primary key by `(lsn desc)` (or
`op_ts desc, op_seq desc`), keep `rn = 1` — that single row already encodes the net effect, including
"final state is deleted". Then a single MERGE: matched + op='D' → delete (or set `is_deleted=true` for a
soft delete), matched → update, not matched + op≠'D' → insert. Reducing first is what makes the merge
O(changed keys) instead of O(events), and it makes the operation idempotent.

### Q5. Write the MERGE semantics for an upsert into a Delta/Iceberg table.
**Expected answer.**
```sql
MERGE INTO target t
USING staged s ON t.order_id = s.order_id
WHEN MATCHED AND s.op = 'D'            THEN DELETE
WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
WHEN NOT MATCHED AND s.op <> 'D'       THEN INSERT *
```
Key details: the source **must be unique on the merge key** or the engine throws (Delta) or produces
non-deterministic results; the `updated_at >` guard makes a re-run of an old batch a no-op (idempotent);
and adding a partition predicate to the ON clause (`AND t.order_date >= :lo`) is the single biggest
performance lever because it lets the engine prune files instead of scanning the whole table.

### Q6. How do you do an upsert on a plain Parquet table with no ACID layer?
**Expected answer.** Partition-level overwrite (read-modify-write): identify the affected partitions from
the batch, read those partitions, union with the new rows, dedup with `row_number()` keeping the latest,
and write back with `spark.sql.sources.partitionOverwriteMode=dynamic` + `mode("overwrite")` so only those
partitions are replaced. It's not atomic (readers can see a partition mid-swap) and it's why Delta/Iceberg
exist — say that. Also mention writing to a temp path and swapping, or a two-table blue/green with a view.

### Q7. What's the difference between `INSERT OVERWRITE` static and dynamic partition overwrite?
**Expected answer.** Static: you name the partitions in the statement, so exactly those are replaced — safe
and predictable. Dynamic: partitions are derived from the data being written, and only the partitions
*present in the output* are replaced. The trap: if a bug makes your batch empty, dynamic mode silently
replaces nothing (good) but a partial batch silently replaces a full partition with a subset (bad, and
this is a real data-loss incident pattern). Guard with row-count assertions before the write.

### Q8. Late-arriving data lands for a partition you already published. Options?
**Expected answer.** (1) **Reprocess the affected partition** — read the raw slice for that date plus the
late rows, recompute, overwrite the partition. Clean, and the reason raw/bronze is kept immutable.
(2) **Merge/upsert** into the partition if the table format supports it. (3) **Delta/correction rows** — append
a compensating record and let consumers sum; used in finance where restating history isn't allowed.
(4) **Accept and cap** — define a lateness SLA (e.g. 3 days), reprocess a rolling 3-day window every night,
and treat anything later as an exception. The rolling-window reprocess is the standard batch answer.

---

# Day 20 — Slowly changing dimensions

### Q1. SCD Type 0/1/2/3 — define them in one line each.
**Expected answer.** Type 0: never change (immutable attributes like `signup_date`). Type 1: overwrite,
no history — current state only. Type 2: new row per change with validity range and a current flag —
full history, and facts join to the version that was effective at the event time. Type 3: keep a
`previous_value` column — one step of history, rarely used. Type 4/6 are hybrids (history table /
Type 1+2+3 combined) worth naming to show depth.

### Q2. What columns does an SCD2 table need?
**Expected answer.** The natural/business key (`customer_id`), a surrogate key (`customer_sk`, unique per
version — what facts actually join to), the tracked attributes, `valid_from`, `valid_to` (NULL or
`9999-12-31` for open), `is_current`, and usually a hash of the tracked attributes plus load metadata
(`source_updated_at`, `batch_id`). The `9999-12-31` sentinel over NULL makes `BETWEEN` range joins work
without OR-NULL logic.

### Q3. Walk me through the SCD2 merge algorithm.
**Expected answer.** (1) Read today's source snapshot/changes and dedup to one row per business key.
(2) Join to the current versions (`is_current = true`). (3) Classify: **new key** → insert with
`valid_from = effective_date`, `valid_to = 9999-12-31`, `is_current = true`. **Existing key, tracked-attribute
hash unchanged** → no-op (this is why you hash — comparing 40 columns by hand is where bugs live).
**Existing key, hash changed** → close the old row (`valid_to = effective_date - 1 day` or the exact
timestamp, `is_current = false`) and insert a new version. **Key missing from a full snapshot** → depends on
contract: close it as deleted, or ignore if the feed is incremental. (4) Apply as one atomic MERGE (two
`WHEN MATCHED` branches need the "expand the update into an extra insert row" trick in Delta).

### Q4. Why hash the tracked attributes?
**Expected answer.** One comparison instead of N null-safe comparisons, cheap to store and index, and it
makes "what counts as a change" an explicit, reviewable list rather than something implicit in the join
condition. Details that matter: normalise before hashing (trim, upper, cast, and replace NULL with a
sentinel so `NULL` vs `''` doesn't flip the hash), use a fixed column order, and use a delimiter that can't
appear in the data — otherwise `('ab','c')` and `('a','bc')` collide.

### Q5. `valid_to` — exclusive or inclusive? Does it matter?
**Expected answer.** Yes, enormously, and the only real rule is to be consistent and document it. Half-open
`[valid_from, valid_to)` with `valid_to` = the next version's `valid_from` is the cleanest: no gaps, no
overlaps, and the join is `event_ts >= valid_from AND event_ts < valid_to`. Inclusive end dates force
`date_sub(x, 1)` arithmetic that breaks the moment your grain becomes timestamps instead of dates.

### Q6. How do you join a fact to an SCD2 dimension correctly?
**Expected answer.** As-of join on the event time:
`fact JOIN dim ON fact.customer_id = dim.customer_id AND fact.order_ts >= dim.valid_from AND fact.order_ts < dim.valid_to`.
That's an equi+range join, so Spark hash-partitions on `customer_id` and evaluates the range within — fine.
For current-state reporting, join on `dim.is_current = true` instead, which is a plain equi-join. If you
find yourself doing the as-of join in every query, materialise the surrogate key onto the fact once at load
time — that's the whole point of `customer_sk`.

### Q7. How do you validate an SCD2 table?
**Expected answer.** Assertions as tests: exactly one `is_current = true` per business key; no overlapping
ranges per key (`valid_from < LAG(valid_to)` check via window); no gaps if the contract says continuous;
`valid_from < valid_to` always; surrogate key unique; and row count per key ≥ 1. Run these as a data-quality
job after each load — SCD2 bugs are silent and only surface months later as wrong historical reports.

### Q8. Backfilling SCD2 from a history of snapshots — approach?
**Expected answer.** Order all snapshots by date, compute the tracked-attribute hash per key per snapshot,
and use `LAG(hash) OVER (PARTITION BY key ORDER BY snapshot_date)` to keep only the rows where the hash
changed (plus the first). Then `LEAD(snapshot_date)` gives `valid_to`, with `9999-12-31` for the last. That's
a single windowed pass over all history and it's much simpler than replaying the incremental merge N times —
a good answer to give because it shows you distinguish "rebuild" from "incremental apply".

---

# Day 21 — Idempotency, dedup, restartability

### Q1. Define idempotency for a batch job, and why it's non-negotiable.
**Expected answer.** Running the job twice with the same input produces the same final state as running it
once. It's non-negotiable because retries are guaranteed — task retries, Airflow retries, a manual rerun
after a partial failure, a backfill overlapping the daily run. Without idempotency, every retry corrupts
data and every incident becomes a manual repair. Achieved by: overwrite-by-partition instead of blind
append, MERGE on a business key instead of INSERT, deterministic keys and deterministic ordering, and no
`current_timestamp()` in business logic.

### Q2. Append vs overwrite vs merge — which gives idempotency?
**Expected answer.** Append is *not* idempotent (rerun = duplicates) unless paired with a dedup on read or
a transactional dedup key (e.g. Delta's `txnAppId`/`txnVersion` idempotent-write option, or Kafka-style
exactly-once with offsets in the same transaction). Overwrite-by-partition is idempotent by construction —
the second run replaces the first run's output — and is my default for daily batch. MERGE on a stable key is
idempotent when the match condition is deterministic and the update is guarded (`s.updated_at > t.updated_at`).

### Q3. How do you dedup while keeping the "right" row, deterministically?
**Expected answer.**
```python
w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc(), F.col("ingest_ts").desc(), F.col("_file").asc())
df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
```
The point is the **tiebreaker chain** — with only `updated_at` and true ties, the winner varies per run,
so the job isn't idempotent and downstream diffs flap. `dropDuplicates(["order_id"])` is *not* an
alternative: it keeps an arbitrary row. `dropDuplicates()` on all columns is fine for exact-duplicate
removal only.

### Q4. Why is `dropDuplicates` on a subset dangerous?
**Expected answer.** It keeps a non-deterministic row from each group, so the surviving values of the
*other* columns are arbitrary and change between runs. Also, it's a full shuffle — as expensive as the
window approach with none of the control. Use it only when the rows are byte-identical.

### Q5. Your job failed halfway through writing 30 partitions. What state is the table in and how do you recover?
**Expected answer.** With plain Parquet: an inconsistent mix — some partitions new, some old, possibly one
half-written directory with orphaned files. Recovery: identify the failed batch's partitions (from job
metadata/logs), clean up the temp/orphan files, and re-run the job for exactly those partitions — which
works because the job is partition-idempotent. With Delta/Iceberg it's a non-issue: the commit is atomic,
so either all of it is visible or none is, and you just re-run. Emphasise: write to a staging location and
commit atomically, or use a table format that does it for you.

### Q6. What makes a batch job restartable at a fine grain?
**Expected answer.** Partition the work by a natural unit (usually date) and make each unit independently
computable and independently writable, then track completion per unit — Airflow's per-`logical_date` task
instances do this naturally. Never carry state across units in memory. Store the run manifest (input files
consumed, row counts, output partitions) so a rerun can be verified as equivalent. And keep raw/bronze
immutable so any unit can be recomputed from source at any time.

### Q7. Exactly-once in batch — is it real?
**Expected answer.** "Exactly-once *processing*" isn't achievable end-to-end, but "exactly-once *effect*"
is, and that's what matters: at-least-once delivery plus idempotent application. Concretely: dedup on a
stable event id, atomic commit of output, and offsets/watermarks committed in the same transaction as the
data (or derived from the data itself so they can't diverge). If someone asks for exactly-once, the answer
is "idempotent writes + a dedup key", not a distributed-transaction fantasy.

### Q8. How do you detect duplicates that shouldn't exist, in production?
**Expected answer.** A cheap continuous assertion: `count(*)` vs `count(distinct business_key)` per
partition after every load, alerting on any gap; plus a uniqueness test in the DQ suite. Doing it per
partition keeps it O(partition) and pinpoints the bad batch. Log the top offending keys so triage starts
with evidence.

---

# Day 22 — Data quality, schema evolution, contracts

### Q1. What checks belong in every pipeline, minimum?
**Expected answer.** **Volume**: row count in/out, and count vs a rolling baseline (±X%) to catch a
half-delivered file. **Uniqueness**: primary key has no duplicates. **Completeness**: null rate per critical
column within threshold. **Validity**: domain checks (status in a known set), ranges (amount ≥ 0), type
conformance. **Referential integrity**: fact keys exist in the dimension (orphan rate). **Freshness**:
max(event_ts) is within SLA. **Reconciliation**: sum of a key measure matches the source system. Each check
needs a defined action: fail the job, quarantine the rows, or warn.

### Q2. Fail the batch or quarantine the rows?
**Expected answer.** Depends on blast radius and contract. Fail fast when the problem is structural (schema
changed, 0 rows, key duplicated) — publishing wrong data is worse than publishing late. Quarantine when
the problem is row-local and bounded (5 malformed rows out of 10 M): route them to a reject table with the
raw payload and the reason, publish the rest, alert with the counts, and track the reject rate as a metric.
The unacceptable option is silently dropping rows. Also define a threshold that flips quarantine into
failure (e.g. > 1% rejects).

### Q3. What's a data contract, practically?
**Expected answer.** A versioned, machine-readable agreement between producer and consumer: schema (names,
types, nullability), semantics (grain, units, timezone, what a NULL means), guarantees (freshness SLA,
volume range, uniqueness key), and a change policy (additive changes allowed; breaking changes require a
version bump and a deprecation window). Practically it's a YAML/JSON schema checked in CI on the producer
side and validated at ingest on the consumer side, so drift fails a build rather than a dashboard.

### Q4. How do you handle a new column appearing upstream?
**Expected answer.** Additive change → safe. With an explicit reader schema, the new column is simply not
read (and I get an alert from a schema-diff check rather than a surprise). If it's wanted, add it to the
target with `mergeSchema`/`ALTER TABLE ADD COLUMN` — old rows read NULL. What must *not* happen is silent
auto-merge with no notification: then nobody knows when the column started being populated, and every
backfill boundary becomes a mystery. Log a schema-change event with the batch id.

### Q5. Upstream changes a column's type from int to string. What now?
**Expected answer.** That's a breaking change; it should have been caught by the contract check at ingest,
before any write. Response: stop the pipeline (fail fast), quarantine the batch, and decide with the
producer whether to revert or to version the dataset. Technically: read the raw as string, `try_cast` to
the old type, split conforming/non-conforming, and either widen the target column via a new table version
or maintain a compatibility view. Never silently `cast` — that turns a schema incident into a data
corruption incident.

### Q6. What's the difference between schema-on-read and schema-on-write, and where do you use each?
**Expected answer.** Schema-on-write validates at ingest — the table has a declared schema, bad data is
rejected at the door (silver/gold). Schema-on-read stores whatever arrived and interprets it at query time
(bronze/landing). The lakehouse pattern uses both: land raw exactly as received (replayability, audit),
enforce on promotion to silver. Saying "everything schema-on-read" means every consumer re-implements the
parsing and they will disagree.

### Q7. How do you test a Spark pipeline?
**Expected answer.** Three layers. **Unit**: pure `DataFrame -> DataFrame` transform functions tested with
tiny in-code fixtures covering the edge cases (null key, duplicate, boundary date), asserted with an
exact-row comparison; session-scoped SparkSession fixture. **Integration**: run the job end-to-end against a
small fixture dataset in a temp dir, assert output schema, row counts, and a few golden rows. **Production
assertions**: the DQ checks above running on every real batch. Also: the same transform code path for
backfill and daily, so tests cover both.

### Q8. What is a quarantine table and what should it contain?
**Expected answer.** An append-only table of rejected rows carrying the **raw payload** (the original line
or struct), the **reason code**, the failing column/rule, the source file and offset/line number, the batch
id and timestamp. That's enough to reproduce, fix, and replay without going back to the source system.
Add a dashboard on reject counts per reason — it's the earliest warning of upstream change.

---

# Day 23 — Table formats: Delta / Iceberg / Hudi

### Q1. What problem do table formats solve that Hive-style Parquet directories don't?
**Expected answer.** Atomicity and consistent reads. With directories, a writer's partial output is visible,
"list the files" is the table definition (slow and racy on object storage), and there's no way to update or
delete a row without rewriting a partition non-atomically. Table formats add a **metadata layer** — a
transaction log (Delta) or manifest tree (Iceberg) — giving ACID commits, snapshot isolation, time travel,
schema evolution with column IDs, file-level statistics for skipping, and O(1) file listing.

### Q2. How does Delta's transaction log work?
**Expected answer.** `_delta_log/` holds ordered JSON commits (`00000000000000000001.json`), each an atomic
set of actions: `add file`, `remove file`, `metaData`, `protocol`, `commitInfo`. A reader builds the current
snapshot by replaying commits over the last **checkpoint** (a Parquet summary written every 10 commits by
default). Concurrency is optimistic: a writer reads a snapshot version, writes data files, then attempts to
commit version N+1 — if someone else took it, it re-checks for conflicts (did they touch my files?) and
retries or fails. Time travel = read the snapshot at a version/timestamp.

### Q3. Delta vs Iceberg — the honest comparison.
**Expected answer.** Both give ACID, time travel, schema evolution, and file skipping. **Iceberg**: engine-neutral
by design (Spark/Flink/Trino/Snowflake/BigQuery all first-class), hidden partitioning (partition transforms
like `days(ts)` so queries don't need the partition column, and partition spec can evolve), manifest-based
metadata that scales to very large tables, branching/tagging. **Delta**: deepest Spark/Databricks integration,
excellent MERGE performance, liquid clustering, Unity Catalog governance; open-sourced and now with UniForm
for Iceberg-compatible metadata. Choose Iceberg for a multi-engine open lakehouse, Delta if you're
Databricks-centric. **Hudi**: strongest at streaming upserts and incremental pulls (record-level index,
copy-on-write vs merge-on-read) — pick it for high-frequency mutable ingestion.

### Q4. Copy-on-write vs merge-on-read?
**Expected answer.** COW rewrites whole data files on update — expensive writes, fastest reads, no
compaction debt. MOR writes delete-vectors/log files alongside and merges at read time — cheap writes,
slower reads, needs regular compaction. Batch analytical tables with hourly-or-slower updates → COW.
High-frequency streaming upserts with tolerant readers → MOR. Delta's deletion vectors are essentially MOR
for deletes/updates, which is why `OPTIMIZE` matters after them.

### Q5. `OPTIMIZE`, `VACUUM`, `expire_snapshots` — what does each do and what's the risk?
**Expected answer.** `OPTIMIZE` (Delta) / `rewriteDataFiles` (Iceberg) compacts small files (optionally
Z-ordering/clustering by columns) — transactional, readers never see partial state. `VACUUM` / `expire_snapshots`
deletes data files no longer referenced by any retained snapshot — this is what actually reclaims storage,
**and it destroys time travel beyond the retention window**. Risk: vacuuming with a retention shorter than
your longest-running reader or streaming checkpoint breaks those readers (hence the 7-day default guard).
Also remember `OPTIMIZE` creates new versions, so it inflates storage until vacuumed.

### Q6. How do time travel and `CDF`/incremental reads help operationally?
**Expected answer.** Time travel: reproduce yesterday's report exactly, diff two versions to find what a bad
batch changed, and `RESTORE` to roll back a bad write in seconds instead of a restore-from-backup. Change
Data Feed (Delta) / incremental scan (Iceberg): read only the rows that changed between versions, which
turns a downstream full recompute into an incremental merge — the standard way to build gold tables from
silver without rescanning history.

### Q7. What are the concurrency limits?
**Expected answer.** Optimistic concurrency means concurrent writers to the **same** partitions conflict and
one retries/fails; writers to disjoint partitions generally succeed. So a design with many concurrent
writers to one hot partition will thrash — partition the work so writers don't overlap, or serialise through
a queue. Also, commits are serialised per table, so a very high commit rate (many tiny streaming commits)
becomes a bottleneck and bloats the log — batch the commits.

### Q8. When would you *not* use a table format?
**Expected answer.** Immutable append-only landing zones where you want the rawest possible bytes and no
metadata dependency; tiny reference data where the overhead exceeds the benefit; and environments where the
consuming engines can't read the format (though that's shrinking fast). Also flag the real cost: metadata
maintenance jobs (compaction, vacuum, snapshot expiry) become part of your operational surface.

---

# Day 24 — Advanced SQL & Spark SQL specifics

### Q1. Why avoid Python UDFs, and what's the hierarchy of alternatives?
**Expected answer.** A Python UDF is a black box to Catalyst (no pushdown through it, breaks whole-stage
codegen) and it serialises every row from the JVM to a Python process and back. Hierarchy, best first:
(1) built-in SQL functions / higher-order array functions — always try this first, the built-in library is
huge; (2) `expr`/SQL-native constructs; (3) **pandas UDFs / Arrow-optimised UDFs** — vectorised, batches
transferred via Arrow with zero-copy, typically 3–100× a row-at-a-time UDF; (4) `mapInPandas`/`applyInPandas`
for whole-partition or per-group logic; (5) a Scala/Java UDF registered for SQL if you must have custom
logic at JVM speed; (6) row-at-a-time Python UDF as the last resort.

### Q2. Explain pandas UDF types.
**Expected answer.** *Series→Series* (scalar): vectorised element-wise, the drop-in replacement for a scalar
UDF. *Iterator[Series]→Iterator[Series]*: same but lets you initialise expensive state (a model, a
connection) once per partition. *Series→scalar* (aggregate): a vectorised UDAF usable with `groupBy` and
windows. *`applyInPandas`* (grouped map): gives you the whole group as a pandas DataFrame and returns an
arbitrary-shaped DataFrame — powerful and the easiest way to OOM, because one group must fit in memory.
Control batch size with `spark.sql.execution.arrow.maxRecordsPerBatch`.

### Q3. Write a query for month-over-month growth per category.
**Expected answer.**
```sql
WITH m AS (
  SELECT category, date_trunc('month', order_date) AS mth, SUM(amount) AS rev
  FROM orders JOIN products USING (product_id)
  WHERE status = 'COMPLETED'
  GROUP BY 1, 2
)
SELECT category, mth, rev,
       LAG(rev) OVER (PARTITION BY category ORDER BY mth) AS prev_rev,
       ROUND(100.0 * (rev - LAG(rev) OVER (PARTITION BY category ORDER BY mth))
             / NULLIF(LAG(rev) OVER (PARTITION BY category ORDER BY mth), 0), 2) AS mom_pct
FROM m;
```
Details that score: `NULLIF` to avoid divide-by-zero, aggregating *before* the window, and being ready to
mention that months with no rows are missing entirely — a calendar dimension left-joined in is the fix.

### Q4. Compute a median and a 95th percentile in Spark. Options?
**Expected answer.** `percentile_approx(col, 0.5, accuracy)` — a t-digest/GK sketch, one pass, tunable error,
and the right default at scale. `percentile(col, 0.5)` (exact) requires ordering all values per group and is
expensive/OOM-prone on big groups. `median()` exists in Spark 3.4+. Exact median at scale is genuinely hard;
knowing the approximate function and its accuracy parameter is the expected answer.

### Q5. Sessionisation: group events into sessions with a 30-minute inactivity gap.
**Expected answer.**
```sql
SELECT *, SUM(is_new) OVER (PARTITION BY customer_id ORDER BY event_ts
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS session_num
FROM (
  SELECT *, CASE WHEN unix_timestamp(event_ts)
                    - unix_timestamp(LAG(event_ts) OVER (PARTITION BY customer_id ORDER BY event_ts)) > 1800
                 OR LAG(event_ts) OVER (PARTITION BY customer_id ORDER BY event_ts) IS NULL
            THEN 1 ELSE 0 END AS is_new
  FROM events
);
```
The pattern — flag boundaries, then a running SUM of the flag to make a group id — is the same trick as
gaps-and-islands and is worth naming as such.

### Q6. Deduplicate keeping the latest, in pure SQL, and make it idempotent.
**Expected answer.** `QUALIFY ROW_NUMBER() OVER (PARTITION BY key ORDER BY updated_at DESC, ingest_ts DESC, source_file ASC) = 1`
(or the subquery form on engines without QUALIFY). The idempotency comes entirely from the deterministic
tiebreaker chain — without it the same input yields different output on different runs.

### Q7. CTE vs subquery vs temp view in Spark — any performance difference?
**Expected answer.** In Spark, a CTE referenced once is inlined and there's no difference. A CTE referenced
**multiple times is recomputed each time** unless `spark.sql.optimizer.excludedRules` / CTE reuse
(`spark.sql.cte.reuse`) applies or you explicitly cache — this differs from some databases that materialise
CTEs, and it's a common source of "why did my query read the source three times". If a CTE is expensive and
used repeatedly, materialise it (cache or a temp table).

### Q8. `EXISTS` vs `IN` vs `JOIN` for a filter — how do you choose?
**Expected answer.** Semantically: `JOIN` can multiply rows if the right side has duplicates; `EXISTS`/`IN`
cannot. Correctness: `NOT IN` is broken by NULLs, `NOT EXISTS` isn't. Performance: Spark rewrites `EXISTS`
into a left-semi join and `NOT EXISTS` into a left-anti join, which is exactly what you'd write by hand,
so prefer the semi/anti join form for clarity and safety. Use a plain join only when you actually need
columns from the right side.
