# Week 3 — Performance & production Spark

---

# Day 13 — Skew

### Q1. How do you *detect* skew, concretely?
**Expected answer.** In the Spark UI stage page, look at the task duration and shuffle-read-size
distribution: min / 25th / median / 75th / max. Skew looks like median 3 s, max 8 min, and one task with
10× the shuffle read bytes. Second signal: the stage sits at "199/200 tasks complete" for most of its
runtime. In data: `df.groupBy(key).count().orderBy(desc("count")).show(20)` and compare the top key to the
mean. In code: `df.rdd.glom().map(len).collect()` gives rows per partition directly.

### Q2. Explain salting, with the actual mechanics.
**Expected answer.** For a skewed join key, add a random salt to the big side and explode the small side by
the same salt range:
```python
N = 50
big  = big.withColumn("salt", (F.rand() * N).cast("int"))
small = small.withColumn("salt", F.explode(F.array(*[F.lit(i) for i in range(N)])))
joined = big.join(small, ["key", "salt"]).drop("salt")
```
The hot key's rows now spread over N partitions. Cost: the small side is duplicated N×, so this only works
when the small side is genuinely small. Refinement — only salt the *known hot keys* (isolate them with a
`when(key IN (hot), salted).otherwise(key)`), so you don't pay N× replication for the 99% of keys that are fine.

### Q3. How does AQE skew join work, and when does it not save you?
**Expected answer.** With `spark.sql.adaptive.skewJoin.enabled`, after the shuffle Spark finds partitions
larger than `skewedPartitionFactor` (5×) the median **and** above `skewedPartitionThresholdInBytes`
(256 MB), splits them into sub-partitions, and replicates the corresponding partition of the other side.
It doesn't help: aggregations, window functions, non-shuffle skew, skew below the thresholds, or skew
inside a single partition-file on read. And it needs AQE and a shuffle to exist — a broadcast join has no
skew to fix.

### Q4. The skew is in a `groupBy`, not a join. What now?
**Expected answer.** Two-stage aggregation for associative/commutative aggregates: salt the key, aggregate
partially, strip the salt, aggregate again.
```python
stage1 = df.withColumn("salt", (F.rand()*N).cast("int")).groupBy("key","salt").agg(F.sum("amt").alias("p"))
final  = stage1.groupBy("key").agg(F.sum("p").alias("amt"))
```
This works for sum/count/min/max/approx-distinct. It does **not** work for exact `count(distinct)` or
median directly — for those, dedup on (key, value) first, or use a sketch.

### Q5. What causes skew in the first place, in a real retail dataset?
**Expected answer.** Sentinel and default values: `customer_id = 'GUEST'`/NULL/'-1', `store_id = 0` for
online, `country='US'` in a US-heavy business, a single mega-tenant in a multi-tenant platform, and
bot traffic concentrated on one session_id. Also time skew: a Black-Friday date partition that's 50× a
normal day. The fix is often upstream/semantic (split the guest bucket, filter bots) rather than a Spark
trick — say that out loud; it scores well.

### Q6. When is broadcasting the right fix for skew?
**Expected answer.** Whenever the *other* side of the join is small enough to broadcast, because a
broadcast join has no shuffle and therefore no skewed partition — the hot key's rows stay where they are and
are processed in parallel across whatever partitions they sit in. This is why "reduce the dimension, then
broadcast it" is the cheapest skew fix available and should be your first idea, before salting.

### Q7. Skewed *writes*: one output partition is 100× the others. What do you do?
**Expected answer.** That's `partitionBy` on a skewed column. Options: add a secondary partition column or a
bucketing column to split the hot partition, use `repartition(n, partition_col)` so the hot value spreads
over n files, or set `maxRecordsPerFile` so Spark rolls a new file every N rows. Also revisit the partition
scheme — if one value is 100×, it probably shouldn't be a partition column.

### Q8. How do you prove the fix worked?
**Expected answer.** Same job, same input, compare: stage wall-clock, max/median task duration ratio, total
shuffle read, spill bytes, and total executor-seconds (the cost number). "Runtime went from 47 min to 6 min
and max-task/median-task went from 92× to 1.8×" is the sentence you want ready for an interview.

---

# Day 14 — File formats, pushdown, pruning

### Q1. Describe Parquet's physical layout.
**Expected answer.** A file is a set of **row groups** (default ~128 MB); each row group holds one
**column chunk** per column; each chunk is a series of **pages** (~1 MB) with its own encoding
(dictionary, RLE, bit-packing, delta) and compression (snappy/zstd). The footer holds the schema plus
per-row-group, per-column **statistics** (min, max, null count) and optionally column indexes and bloom
filters. Readers use the footer to skip row groups and pages entirely.

### Q2. Predicate pushdown vs partition pruning vs column pruning — three different things.
**Expected answer.** **Partition pruning** happens at plan time from the *directory* layout —
`WHERE order_date='2026-01-05'` skips whole folders, so it never even lists those files. **Predicate
pushdown** happens at read time inside the file — the filter is handed to the Parquet reader, which skips
row groups whose min/max can't match. **Column pruning** limits which column chunks are read at all.
Partition pruning is the biggest win by far; pushdown only helps when data is sorted/clustered on the
predicate column, because otherwise every row group's min/max spans the whole range.

### Q3. Why does pushdown often *not* help even though the plan shows `PushedFilters`?
**Expected answer.** Because `PushedFilters` means the filter was *offered* to the reader, not that it
skipped anything. If the data isn't clustered on that column, every row group contains values across the
full range, so no group can be eliminated. The fix is physical: sort/`repartitionByRange`/Z-order the data
by the common filter columns at write time so min/max ranges become narrow and disjoint.

### Q4. Parquet vs ORC vs Avro — when each?
**Expected answer.** Parquet: columnar, the default for analytical lake storage, best ecosystem support.
ORC: also columnar, historically better in the Hive/Tez stack, has built-in lightweight indexes and bloom
filters and slightly better compression on some workloads; on Spark the difference is small. Avro:
row-oriented with a rich schema and strong schema-evolution rules — right for *write-heavy, whole-row*
access, i.e. landing/raw ingestion and Kafka payloads, wrong for analytics. Rule: row format for
transport/landing, columnar for analytics.

### Q5. Snappy vs gzip vs zstd for Parquet?
**Expected answer.** Snappy: fast compress/decompress, moderate ratio — the historical default, CPU-cheap.
Gzip: better ratio, much slower — and for *CSV/JSON* it's fatal because gzip isn't splittable (one file =
one task). Zstd: the current best default — near-gzip ratio at near-snappy speed, tunable level; worth
switching to on new pipelines (`spark.sql.parquet.compression.codec=zstd`). Note the splittability issue is
about the *container*: Parquet is splittable at row-group level regardless of the page codec.

### Q6. What's the ideal file size and why?
**{Expected answer.}** 128 MB – 1 GB per file, matching or exceeding the row-group size. Smaller and you pay
per-file open cost, more task scheduling, and driver-side file listing (on S3, listing is the killer —
thousands of LIST calls). Larger and a single task's work becomes coarse and skew-prone, and you lose
parallelism for small queries. On object storage lean toward the larger end (256 MB–1 GB) because listing
and request latency dominate.

### Q7. How do you choose partition columns for a table?
**Expected answer.** Low cardinality, always present in downstream filters, and yielding partitions of at
least ~1 GB. Date (or date + one more dimension) is almost always right. Avoid: high-cardinality columns
(customer_id → millions of directories, metastore meltdown), columns not used in filters (pure overhead),
and over-partitioning (`year=/month=/day=/hour=` when nobody queries by hour). If the natural filter column
is high-cardinality, use *bucketing* or *clustering/Z-order* instead of partitioning.

### Q8. Schema evolution in Parquet — what's safe?
**Expected answer.** Safe: adding a nullable column (old files read it as NULL), widening a type
(int→long, float→double), adding a field to a struct. Unsafe: renaming (unless the format tracks field IDs
like Iceberg), reordering when readers use position, narrowing types, changing a nullable column to
required. Spark needs `mergeSchema=true` to union schemas across files, which costs a footer read of every
file — fine for a few hundred, painful for a million. Iceberg/Delta solve this properly with column IDs and
a metadata layer.

---

# Day 15 — Small files, compaction, bucketing

### Q1. Why are small files such a problem?
**Expected answer.** Three separate costs. (1) **Planning**: the driver must list and read the footer of
every file — on S3 that's thousands of round-trips before a single row is read. (2) **Execution**: one task
per file (roughly), each with ~4 MB open cost and full scheduling overhead — 100 000 tasks doing 200 KB each.
(3) **Metadata**: on Hive metastore/HDFS, NameNode memory per file. A job that reads 50 000 × 1 MB files can
spend 90% of its runtime not reading data.

### Q2. Where do small files come from?
**Expected answer.** Streaming micro-batches (one file per trigger per partition), `partitionBy` on a
column crossed with N shuffle partitions, over-parallelised writes, per-event or per-tenant writes, and
incremental appends that add a file per run. Any of these compounding over a year is the classic
"our table has 4 million files" incident.

### Q3. How do you compact?
**Expected answer.** Read a bounded slice (e.g. one date partition), `repartition` to the target file count
(`ceil(bytes / 256MB)`), write to a temp location, then atomically swap — or, on Delta/Iceberg, run
`OPTIMIZE` / `rewriteDataFiles`, which does this transactionally with no readers seeing partial state. Run
it as a scheduled maintenance job on recent partitions, and set the writer up so it doesn't reintroduce the
problem (`repartition(partition_col)`, `maxRecordsPerFile`, optimized writes / auto-compaction).

### Q4. What is bucketing and when is it worth it?
**Expected answer.** `write.bucketBy(n, "key").sortBy("key").saveAsTable(...)` pre-hashes rows into n files
per partition by the key. Two bucketed tables with the **same key and the same bucket count** can be
joined with **no shuffle** — Spark knows co-located rows are already partitioned identically. Worth it when:
the same large-to-large join runs many times a day on a stable key, and the table is written by Spark and
registered in a metastore. Not worth it when: the key changes, bucket counts differ (shuffle comes back),
the data is skewed (skew is baked into a bucket file), or you need frequent appends (each write adds files
per bucket, so you still need compaction).

### Q5. Bucketing vs partitioning vs Z-ordering/clustering — pick one for each scenario.
**Expected answer.** *Filter by date every query* → partition by date. *Repeated join on customer_id* →
bucket by customer_id. *Ad-hoc filters on several high-cardinality columns* → Z-order / liquid clustering
(sorts data so min/max stats on multiple columns become selective, enabling data skipping without
directory explosion). They compose: partition by date, cluster within the partition.

### Q6. What is data skipping and how do you make it work?
**Expected answer.** The engine keeps per-file (and per-row-group) min/max/null stats and consults them
before reading. It works only when data is *physically clustered* on the filtered column, so the write path
must sort or Z-order. Delta keeps stats for the first 32 columns by default — put your filter columns early
in the schema or configure `dataSkippingNumIndexedCols`. High-cardinality equality filters additionally
benefit from bloom filters.

### Q7. `maxRecordsPerFile` — what problem does it solve?
**Expected answer.** It caps rows per output file, rolling to a new file when exceeded. It's the guard
against one enormous file when a single partition is huge (a skewed write), and it makes file sizes
predictable without a `repartition` shuffle. Set it together with `repartition(partition_col)` so you get
"one partition per task, split into predictable chunks".

### Q8. You inherit a table with 2 million files. First 24 hours?
**Expected answer.** (1) Measure: file count and size histogram per partition — find whether it's uniform or
concentrated in recent/hot partitions. (2) Stop the bleeding: fix the writer (repartition before write,
enable auto-compaction/optimized writes) so today doesn't get worse. (3) Compact backwards in bounded
batches, oldest-and-coldest first, one partition at a time, verifying row counts and checksums before
swapping. (4) Add a scheduled compaction + `VACUUM`/expire-snapshots job with retention. (5) Add a
monitoring metric (files per partition) with an alert threshold so it can't silently regress.

---

# Day 16 — Caching, persistence, checkpointing

### Q1. When should you cache, and when is caching actively harmful?
**Expected answer.** Cache when a DataFrame is used by **more than one action** and recomputation is
expensive — e.g. an intermediate that feeds three different aggregations, or an iterative algorithm.
Harmful when: it's used once (pure overhead), it's large enough to evict other cached blocks or steal
execution memory (causing spill), or it *blocks optimisation* — a cached plan is a barrier, so filters
below it can't be pushed into the cached scan. Also, caching a wide DataFrame you then project down from is
a waste; cache the projected/filtered version.

### Q2. Storage levels — which do you use?
**Expected answer.** `MEMORY_AND_DISK` is the DataFrame default (`cache()`) and the sensible choice: blocks
that don't fit spill to local disk instead of being recomputed. `MEMORY_ONLY` risks silent recomputation of
evicted partitions. `MEMORY_AND_DISK_SER` (RDD) trades CPU for space — less relevant for DataFrames which
are already stored in compact columnar/Tungsten form. `DISK_ONLY` for very large intermediates where
recomputation is much more expensive than disk I/O. `_2` variants replicate for fault tolerance — rarely
worth it in batch.

### Q3. `cache()` is lazy — what's the practical consequence?
**Expected answer.** Nothing is cached until an action materialises it, so the *first* action pays the full
cost. If you want to control when that happens (e.g. before a timing measurement, or to fail fast), trigger
it explicitly with `df.count()`. Also remember to `unpersist()` when done — cached blocks otherwise hold
memory for the life of the session and evict things that matter more.

### Q4. `cache()` vs `checkpoint()` — what's the difference and when do you need checkpoint?
**Expected answer.** `cache` stores the data but keeps the **lineage**, so a lost block is recomputed from
source. `checkpoint()` writes to reliable storage (HDFS/S3) and **truncates the lineage**. You need
checkpointing when the lineage itself is the problem: long iterative loops (the plan grows until the driver
chokes on planning/StackOverflows), or repeated self-joins/unions in a loop. `localCheckpoint()` truncates
lineage using executor storage — faster, not fault-tolerant. In batch pipelines, the pragmatic alternative
is to write the intermediate to a table and read it back, which does the same thing and is debuggable.

### Q5. Broadcast variables vs broadcast joins — same thing?
**Expected answer.** Related but distinct. A broadcast *join* is a Catalyst strategy Spark chooses. A
broadcast *variable* (`sc.broadcast(obj)`) is an explicit API to ship a read-only Python/JVM object to every
executor once, instead of serialising it into every task closure — used for lookup dicts, ML models, config,
regex sets used inside a UDF. Both are shipped once per executor and cached there; call `.unpersist()`/
`.destroy()` when done.

### Q6. Accumulators — what are they good for and what's the correctness caveat?
**Expected answer.** Executor-side counters aggregated on the driver, used for observability: rows rejected,
malformed records, cache misses. The caveat: they are only **exactly-once inside actions and successful
tasks** — a task retried after a failure, or a speculative duplicate, can double-count, and accumulators
updated inside *transformations* may be counted multiple times if a stage is recomputed. So: fine for
monitoring, never for business-critical numbers. For real counts, compute them as a DataFrame aggregate.

### Q7. Someone says "the job runs the same expensive filter three times". How do you confirm and fix?
**Expected answer.** Confirm in the Spark UI: three jobs each containing the same scan stage, or the same
`Scan parquet` node appearing in three query plans with matching read sizes. Fix: cache the shared
intermediate (after projecting/filtering it down) and trigger it once, or restructure so one pass computes
all three results with `GROUPING SETS`/conditional aggregation, or materialise the intermediate to a table.
Prefer restructuring over caching where possible — it survives memory pressure.

### Q8. Does `cache()` survive across Spark applications?
**Expected answer.** No — cached blocks live in the executors of that application and die with it. Anything
that must survive is a write to storage (a table). This is exactly why "cache the dimension" is not an
answer for a nightly job that runs once — the cache never gets a second reader.

---

# Day 17 — Memory, sizing, OOM triage

### Q1. Draw the executor memory model.
**Expected answer.** Container total = `spark.executor.memory` (JVM heap) + `spark.executor.memoryOverhead`
(default max(384 MB, 10%) — off-heap: Python workers, netty buffers, JVM metaspace) + optionally
`spark.memory.offHeap.size`. Inside the heap: **reserved** (~300 MB), then `spark.memory.fraction`
(default 0.6) is the **unified region**, split by `spark.memory.storageFraction` (0.5) into
**storage** (cached blocks) and **execution** (shuffle/sort/aggregation buffers). The split is soft:
execution can evict storage down to the storage floor, but storage cannot evict execution. The remaining
40% is **user memory** for your own objects and Spark internal metadata.

### Q2. Which OOM is it: driver, executor heap, or overhead? How do you tell them apart?
**Expected answer.** *Driver OOM* — stack trace in the driver log, usually after `collect`/`toPandas`/a
broadcast, or with huge task counts. *Executor heap OOM* (`java.lang.OutOfMemoryError: Java heap space`) —
a partition too big, a huge `collect_list` group, or a big broadcast landing on the executor. *Overhead
kill* — "Container killed by YARN for exceeding memory limits" / K8s OOMKilled with no Java stack trace;
that's off-heap: PySpark worker memory, too many cores per executor, large Arrow batches. Fix respectively:
don't collect / increase partitions & fix skew / raise `memoryOverhead` and lower cores per executor.

### Q3. How do you size executors for a 2 TB daily job?
**Expected answer.** Start from the shape, not a formula: 4–5 cores per executor (beyond that, HDFS/S3
throughput per JVM plateaus and GC pauses worsen), ~4–8 GB heap per core, plus 10–15% overhead — so a
typical executor is 5 cores / 32 GB. Total cores ≈ target parallelism; aim for shuffle partitions such that
each holds 128–200 MB, and total tasks a small multiple (2–4×) of total cores so waves are balanced. Then
iterate from the UI: spill → more partitions or memory; idle cores → more partitions; GC time > 10% → fewer
cores per executor or more heap. Say explicitly that you'd validate with one run, not compute it in one shot.

### Q4. Why are "fewer, fatter executors" and "more, smaller executors" both wrong sometimes?
**Expected answer.** Fat executors (e.g. 1 per node, 30 cores): fewer JVMs, more broadcast/cache sharing,
but long GC pauses, HDFS client contention, and one failure loses a lot of cached work. Thin executors
(1 core each): great isolation and fast GC, but broadcast variables and cached data are duplicated per JVM,
and overhead memory is paid per executor. 4–5 cores is the empirical sweet spot precisely because it's
between the two failure modes.

### Q5. What is dynamic allocation and what breaks with it?
**Expected answer.** `spark.dynamicAllocation.enabled` lets the app add executors when tasks are backlogged
and release idle ones. It needs an **external shuffle service** (or `shuffleTracking` on K8s) so shuffle
files survive executor removal. What breaks: cached data on removed executors is lost, jobs with a long
single-task tail hold the whole allocation, and aggressive scale-down can thrash. Great for multi-tenant
clusters and bursty batch; less relevant on ephemeral job clusters sized per job.

### Q6. GC time is 30% of task time. What do you do?
**Expected answer.** First confirm it's real (UI stage page, GC time column). Then: reduce object churn —
prefer built-in DataFrame ops over Python UDFs and RDD object pipelines; reduce per-task data (more
partitions); reduce cores per executor so each has more heap; consider G1GC with a larger heap
(`-XX:+UseG1GC`) which handles large heaps better than ParallelGC; and check for a big cache competing with
execution memory (`storageFraction`). Very often the real answer is "the partition is too big", not a GC flag.

### Q7. What's different about memory in PySpark specifically?
**Expected answer.** DataFrame operations run in the JVM, so pure DataFrame PySpark has no Python memory
concern. But any Python UDF, `mapInPandas`, or RDD operation spawns **Python worker processes outside the
JVM heap** — their memory comes from `memoryOverhead` (or `spark.executor.pyspark.memory`). So a job with
Arrow UDFs and 16 cores per executor can have 16 Python processes each holding an Arrow batch, and gets
OOMKilled while the heap looks fine. Lower cores per executor, cap `spark.sql.execution.arrow.maxRecordsPerBatch`,
raise overhead.

### Q8. Give the triage checklist you'd run on any "job got slower" ticket.
**Expected answer.** (1) Did the *input* change — row count, file count, new skewed value? (2) Compare the
Spark UI against a known-good run: which stage grew? (3) Within that stage: task duration distribution
(skew), shuffle read/write bytes (a plan change — did a broadcast become a SMJ?), spill bytes (memory),
GC time. (4) Diff the physical plan against the good run. (5) Check cluster-side: fewer executors granted,
noisy neighbours, storage throttling. (6) Only then start changing configs — and change one thing at a time
with a measured before/after.

---

# Day 18 — End-to-end tuning lab

### Q1. What's your general order of operations when tuning?
**Expected answer.** Cheapest and most impactful first: (1) **read less** — partition pruning, column
pruning, filter early, better file sizes. (2) **shuffle less** — broadcast the small side, remove redundant
distinct/repartition, pre-aggregate before joining, bucket if the join repeats. (3) **balance** — fix skew,
right-size shuffle partitions. (4) **compute cheaper** — replace UDFs with built-ins, avoid `count(distinct)`,
avoid unnecessary sorts. (5) *Only then* resources — more/bigger executors. Engineers who start at (5) burn
money without fixing anything.

### Q2. What are the 5 numbers you'd quote to prove a tuning win?
**Expected answer.** Wall-clock runtime; total executor-core-seconds (the actual cost); bytes read; bytes
shuffled; and max-task/median-task ratio. Optionally spill bytes and $ per run. Runtime alone can improve
just because you threw hardware at it — core-seconds is the honest metric.

### Q3. A job reads 2 TB but the output is 5 GB. What does that tell you?
**Expected answer.** That the filtering happens too late or the layout is wrong. Check whether the `WHERE`
column is a partition column (add or change the partitioning), whether the data is clustered so row-group
skipping can work, and whether you're selecting all columns when you need six. A 400:1 read-to-write ratio
is almost always a layout problem, not a compute problem.

### Q4. The stage has 200 tasks; 199 finish in 10 s and one runs 25 minutes. Diagnose out loud.
**Expected answer.** Classic key skew. Confirm by comparing that task's shuffle read bytes to the median in
the UI, then find the hot key with a `groupBy(key).count()` on the input. Fix path: is the other side
broadcastable? → broadcast, no shuffle, no skew. Is it an aggregation? → two-stage salted aggregate. Is it a
join with a big other side? → enable AQE skew join, and if the hot key list is short, isolate and salt just
those keys. Verify with max/median task ratio afterwards.

### Q5. Your job spills 800 GB to disk. Walk through it.
**Expected answer.** Spill means per-task working set > execution memory. Levers in order: raise shuffle
partitions (smaller working set per task — usually the fix and it's free); check skew (one task spilling
everything); reduce data before the shuffle (project, filter, pre-aggregate); reduce cores per executor so
each core gets more of the heap; raise `spark.memory.fraction` only if user memory is genuinely idle. Adding
executor memory is the last resort because it scales cost linearly.

### Q6. When is the correct answer "rewrite the query" rather than "tune Spark"?
**Expected answer.** When the plan shows work that shouldn't exist: a Cartesian/nested-loop join from a
missing or non-equi condition, multiple `count(distinct)` expansions, a `distinct` compensating for a
fan-out join, a window with no `PARTITION BY`, repeated scans of the same source, or a UDF doing what a
built-in does. No config fixes an O(n²) plan.

### Q7. What do you check *before* you're allowed to say "we need a bigger cluster"?
**Expected answer.** That the job is actually CPU/IO-bound and not waiting: is executor CPU utilisation
high, or are cores idle because there are 12 partitions and 200 cores? Is the tail a single task (skew)?
Is time going to file listing on S3 (small files)? Is it GC? A bigger cluster only helps when every core is
busy doing necessary work — otherwise you're paying more for the same critical path.

### Q8. Tell me a tuning story in STAR form. (Rehearse one now.)
**Expected answer.** *Situation*: nightly order-enrichment job on ~2 TB missing its 06:00 SLA, running 3h20.
*Task*: get it under an hour without new hardware. *Action*: Spark UI showed one stage at 78% of runtime
with max task 41× median — skew on a `customer_id='GUEST'` sentinel holding 38% of rows; also the dimension
was 240 GB because nobody pruned columns. Pruned the dimension to 6 columns and filtered to active
customers → 1.4 GB → broadcast join, shuffle eliminated for that join; split the GUEST bucket into a
separate code path since those rows don't need customer attributes at all; raised shuffle partitions from
200 to 1200 and enabled AQE coalescing. *Result*: 3h20 → 38 min, shuffle bytes 4.1 TB → 260 GB, cluster
core-seconds down 71%, SLA met with headroom; added a files-per-partition and max/median-task alert so the
regression can't come back silently.
