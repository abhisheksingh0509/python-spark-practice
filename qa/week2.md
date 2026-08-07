# Week 2 — Spark core & internals

---

# Day 7 — Architecture and the execution model

### Q1. Walk me through what happens when I call `spark.read.parquet(...).filter(...).groupBy(...).count()` and then `.show()`.
**Expected answer.** Everything before `.show()` is lazy — it builds an unresolved logical plan. `.show()`
is an action, so the driver hands the plan to Catalyst: analysis (resolve columns against the catalog) →
logical optimisation (predicate pushdown, column pruning, constant folding) → physical planning (pick
join/aggregate strategies, cost-based where stats exist) → codegen. The DAGScheduler cuts the physical
plan into **stages** at shuffle boundaries, each stage becomes a **TaskSet** with one task per output
partition, the TaskScheduler ships tasks to executors honouring data locality, executors run them and
write shuffle files to local disk, and the driver collects the final rows. One **job** per action; a
stage boundary wherever data must move between partitions.

### Q2. Driver vs executor — what lives where, and what kills each?
**Expected answer.** The driver holds the SparkContext, the DAG/task scheduler, the broadcast metadata,
and the results of `collect()`/`toPandas()`. Executors hold the task threads, the block manager (cached
blocks + shuffle data), and the actual row processing. The driver OOMs from `collect()` on a large
result, from too many partitions/tasks (metadata is per-task), or from broadcasting something huge.
Executors OOM from skewed partitions, huge `collect_list`/`groupByKey` groups, or too little memory
per core.

### Q3. Narrow vs wide transformation — define, and give three of each.
**Expected answer.** Narrow: each output partition depends on exactly one input partition — no data
movement, pipelined into the same stage. Examples: `map`, `filter`, `withColumn`, `union`,
`coalesce` (narrow, that's the point), `mapPartitions`. Wide: an output partition depends on many input
partitions, forcing a shuffle and a new stage. Examples: `groupBy`, `join` (unless broadcast),
`distinct`, `repartition`, `orderBy`, `window` with a PARTITION BY. Counting the wide ones in your plan
tells you the number of stages.

### Q4. How is the number of tasks decided in each stage?
**Expected answer.** For a read stage: the number of input splits — for Parquet that's driven by file
count and `spark.sql.files.maxPartitionBytes` (default 128 MB), so 120 tiny files → 120 tasks regardless
of total size, and one 10 GB unsplittable gzip file → 1 task. For a post-shuffle stage:
`spark.sql.shuffle.partitions` (default 200), unless AQE coalesces them at runtime. That's why the two
levers "how many files do I read" and "how many shuffle partitions" are the first things I check.

### Q5. What is a shuffle, physically?
**Expected answer.** Map-side tasks partition their output by `hash(key) % numPartitions`, sort/spill it,
and write it to **local disk** as shuffle blocks plus an index file. Reduce-side tasks then fetch their
block from every map task over the network. So a shuffle costs disk write + network transfer + disk read
+ (usually) a sort, and it's an all-to-all pattern: M×R connections. It's also the recovery boundary —
if a reduce task fails, Spark can re-fetch; if a map output is lost, the whole map stage may be recomputed.

### Q6. Explain `transformation` laziness in terms of a real benefit, not just theory.
**Expected answer.** Laziness lets Catalyst see the *whole* pipeline before executing, so it can push a
`filter` written at the end of your code down to the scan, prune columns you never select, collapse
adjacent projections, and choose a broadcast join based on the post-filter size estimate. If Spark
executed eagerly, `df.select(60 cols).filter(one day)` would read everything. The practical consequence:
write readable code in logical order and let the optimiser reorder — but *do* check `explain()` to
confirm it actually did.

### Q7. What are speculative execution and the difference between a failed task and a straggler?
**Expected answer.** A straggler is a task that's still running far slower than its peers (bad node,
skewed partition). `spark.speculation=true` launches a duplicate of tasks running well beyond the median
and takes whichever finishes first. It rescues hardware stragglers; it does *not* fix skew — a duplicate
of a task processing 40% of the rows is just as slow, and you've now doubled the cost. Fix skew at the
data level.

### Q8. `local[*]` vs `yarn` vs `k8s` deploy modes; client vs cluster mode?
**Expected answer.** Master = where resources come from (local threads, YARN RM, Kubernetes API).
Deploy mode = where the *driver* runs: client mode puts the driver in your submitting process (good for
notebooks/REPL, but the driver dies if your laptop or edge node dies, and the network hop matters),
cluster mode puts the driver inside the cluster (correct for scheduled production jobs). Airflow-submitted
batch jobs should be cluster mode.

---

# Day 8 — Catalyst, Tungsten, AQE, reading plans

### Q1. RDD vs DataFrame vs Dataset — when would you ever drop to RDD today?
**Expected answer.** DataFrame is the default: Catalyst optimises it and Tungsten stores it off-heap in
a compact binary format, and PySpark DataFrame ops execute entirely in the JVM. RDDs are opaque to the
optimiser and, in Python, pay serialisation to a Python worker per row. Dataset (typed) is Scala/Java
only. I drop to RDD only for genuinely non-relational work: custom partitioners, `zipWithIndex`,
`mapPartitions` over an external connection with awkward state, or legacy code. In PySpark I'd usually
reach for `mapInPandas`/Arrow UDFs before RDDs.

### Q2. Walk through Catalyst's four phases.
**Expected answer.** (1) **Analysis** — resolve relations/attributes against the catalog, type-check.
(2) **Logical optimisation** — rule-based: predicate pushdown, column pruning, constant folding,
boolean simplification, null propagation, limit pushdown, subquery decorrelation. (3) **Physical
planning** — generate candidate physical plans (broadcast vs sort-merge vs shuffle-hash join, hash vs
sort aggregate) and pick using statistics. (4) **Code generation** — whole-stage codegen fuses the
operators in a stage into a single generated Java method to avoid virtual calls and materialising
intermediate rows.

### Q3. What is Tungsten and what does whole-stage codegen actually buy?
**Expected answer.** Tungsten = memory management and binary processing: `UnsafeRow` off-heap layout
(no JVM object header per value, no GC pressure), cache-aware sorting, and code generation. Whole-stage
codegen collapses a chain like scan→filter→project→hash-agg into one tight loop, eliminating per-row
virtual function calls and intermediate objects — often 3–10× on CPU-bound stages. In the plan, operators
with a `*` and a bracketed codegen id are fused; operators *without* it (e.g. anything involving a
Python UDF) break the chain, which is a concrete reason to avoid Python UDFs.

### Q4. What does AQE do, and name the three optimisations.
**Expected answer.** Adaptive Query Execution re-optimises the plan at runtime using actual shuffle
statistics rather than estimates. (1) **Coalesce shuffle partitions** — merges tiny post-shuffle
partitions so 200 configured partitions become e.g. 12 real tasks. (2) **Switch join strategy** —
converts a planned sort-merge join into a broadcast hash join when the actual side turns out small
(this is why a filter that the optimiser couldn't estimate still gets you a broadcast).
(3) **Skew join handling** — detects partitions far above the median and splits them into sub-partitions,
replicating the matching side. It's on by default in Spark 3.2+; the reason to *disable* it is to
reproduce or reason about a deterministic plan.

### Q5. How do you read `explain(mode="formatted")` — what do you look for first?
**Expected answer.** Top-down: (1) the scan node — check `PushedFilters` and the `ReadSchema` to confirm
predicate pushdown and column pruning happened, and `PartitionFilters` to confirm partition pruning.
(2) Every `Exchange` — each one is a shuffle; count them and ask if each is necessary. (3) The join
operator names — `BroadcastHashJoin` vs `SortMergeJoin` vs `ShuffledHashJoin`, and whether the small side
is really the broadcast side. (4) `Sort` nodes you didn't ask for. (5) Missing `*` codegen markers,
which flag Python UDF boundaries.

### Q6. `explain()` vs the Spark UI SQL tab — what does the UI give you that the plan doesn't?
**Expected answer.** Actual numbers: rows output per operator, bytes shuffled, spill to disk/memory,
task duration distribution (min/median/max — the skew tell), and time in GC. The plan tells you *what
Spark intends*; the UI tells you *what it cost*. Every real tuning story I tell should be sourced from
the UI: "median task 4 s, max task 6 min, 40 GB spill on one task" is a diagnosis; "the join looked slow"
is not.

### Q7. What statistics does Spark use for cost-based decisions, and how do you get good ones?
**Expected answer.** Row count and per-column stats (distinct count, min/max, null count, avg length).
Sources: Parquet footer metadata (sizes), and `ANALYZE TABLE t COMPUTE STATISTICS FOR COLUMNS ...` for
proper column stats in the metastore. CBO (`spark.sql.cbo.enabled`) is off by default and only helps if
stats exist. Without stats, Spark falls back to size-in-bytes heuristics, which is exactly why AQE's
runtime re-planning matters so much in practice.

### Q8. Name three optimiser rules and a case where each fails to fire.
**Expected answer.** *Predicate pushdown* — fails through a non-deterministic function, a Python UDF, or
across an aggregate it can't prove is safe. *Column pruning* — defeated by `SELECT *` or by a UDF taking
a whole struct/row. *Constant folding* — defeated when the "constant" comes from a UDF or a non-deterministic
expression like `rand()`/`current_timestamp()` used mid-plan. The general lesson: opaque functions are
optimiser barriers.

---

# Day 9 — DataFrame API in anger

### Q1. Why declare a schema explicitly instead of `inferSchema=True`?
**Expected answer.** Inference costs an extra full (or sampled) pass over the data, and it's
*non-deterministic across runs*: a column that's all digits today infers as long, tomorrow's file has a
leading zero or an empty string and it becomes string — and every downstream join key type-mismatches.
Explicit `StructType` (or a DDL string) makes the contract loud, fails fast on drift, and is faster.

### Q2. `withColumn` in a loop over 200 columns — what's wrong?
**Expected answer.** Each `withColumn` adds a new Projection node, so you build a 200-deep logical plan;
analysis becomes quadratic and the driver can spend minutes (or StackOverflow) just planning. Use a
single `select(*exprs)` or `withColumns({...})` (Spark 3.3+) to apply them in one projection.

### Q3. How do NULLs behave in Spark comparisons and joins?
**Expected answer.** Same three-valued logic as SQL: `NULL = NULL` is NULL, so null keys never join and
`filter(col("x") != 'a')` drops rows where x is NULL. Use `<=>` (`eqNullSafe`) for null-safe equality,
`isNull`/`isNotNull` for filters, and `coalesce` to give nulls a sentinel before joining — but be careful,
bucketing all nulls into one sentinel key creates instant skew. Aggregates skip nulls; `count(*)` doesn't.

### Q4. `filter` before or after `join` — does the order in code matter?
**Expected answer.** Usually not, because Catalyst pushes deterministic filters below joins. It *does*
matter when the filter isn't pushable (Python UDF, non-deterministic expression) or when the filter is on
the outer side of an outer join, where pushing it would change semantics. Write it early anyway — it costs
nothing and it survives cases where the optimiser gives up.

### Q5. How do you handle a nested struct/array column?
**Expected answer.** Dot access for structs (`col("meta.channel")`), `explode` / `explode_outer` to flatten
arrays into rows (use `_outer` unless you intend to drop rows with empty arrays), `posexplode` when you need
the index, `arrays_zip` to align parallel arrays before exploding, and the higher-order functions
`transform`/`filter`/`aggregate`/`exists` to work *inside* an array without exploding — which avoids blowing
up row counts and is much faster than an explode-aggregate round trip.

### Q6. Difference between `cast`, `try_cast`, and what happens on a bad cast?
**Expected answer.** `cast` in ANSI mode (`spark.sql.ansi.enabled=true`, the default in Spark 4) *throws*
on invalid input; in legacy mode it silently yields NULL. `try_cast` always yields NULL on failure without
failing the job. For ingestion I want `try_cast` plus an explicit "why was this NULL" reject column, so a
type problem is visible instead of being a silent data-loss event.

### Q7. `union` vs `unionByName` — and the trap.
**Expected answer.** `union` matches columns **by position**, so two frames with the same columns in a
different order will silently produce garbage (city values landing in the country column). `unionByName`
matches by name, and `allowMissingColumns=True` fills absent columns with NULL — which is how you handle a
schema-drifted daily snapshot. Always `unionByName` in production code.

### Q8. How do you add a deterministic surrogate key?
**Expected answer.** `monotonically_increasing_id()` is unique but *not* consecutive and not stable across
runs, so it's fine for a temporary within-job id and wrong for a persisted key. For a persisted surrogate
key: a hash of the natural key (`xxhash64`/`sha2` of concatenated, null-normalised, delimiter-separated
business columns) gives a deterministic, reproducible, join-safe key — my default. A true sequential key
needs `row_number()` over a full ordering (a single-partition sort — avoid) or a max-key + offset pattern
in the merge.

---

# Day 10 — Joins

### Q1. Name the join strategies Spark can pick, and the condition for each.
**Expected answer.** **Broadcast hash join** — one side under `autoBroadcastJoinThreshold` (default 10 MB,
by *estimated* size); the small side is collected to the driver and shipped to every executor, so no
shuffle of the big side. **Shuffle sort-merge join** — the default for two large sides: shuffle both by the
key, sort both, merge. **Shuffle hash join** — shuffles both but builds a hash table on the smaller side
instead of sorting; picked when one side is much smaller and `preferSortMergeJoin` is off. **Broadcast
nested loop join** — the fallback for non-equi joins; O(n·m) and the usual cause of a "job that never
finishes". **Cartesian** — no join condition at all.

### Q2. When does a broadcast join *hurt*?
**Expected answer.** When the "small" side isn't: the driver has to collect it (driver OOM), then it's
serialised to every executor (network amplification × N executors, and executor memory pressure). Also when
the estimate is wrong — a highly compressed Parquet file is 8 MB on disk and 400 MB in memory. And a
broadcast forces a driver round-trip, so on a very small job it's pure latency. Fix: raise/lower the
threshold deliberately, or use `broadcast()`/`/*+ BROADCAST(t) */` hints only when you know the true size.

### Q3. How do you actually force / prevent a broadcast?
**Expected answer.** Force: `df.join(broadcast(small), "k")` or SQL hint `/*+ BROADCAST(small) */`.
Prevent: `spark.sql.autoBroadcastJoinThreshold=-1`, or hint `/*+ MERGE(a, b) */`, or `SHUFFLE_HASH`.
Note AQE can still convert to broadcast at runtime; set `spark.sql.adaptive.autoBroadcastJoinThreshold`
too if you need it truly off. Verify with `explain()` — never assume the hint was honoured, hints are
advisory.

### Q4. Left join where the right side has duplicate keys — what happens?
**Expected answer.** Row multiplication: one left row × N matching right rows = N output rows. This is the
number-one cause of "the fact table grew 6× after we added a dimension". Defend by asserting uniqueness of
the join key on the dimension side before joining (a `groupBy(key).count().filter(count > 1).limit(1)` check,
or dedup with `row_number()`), and by comparing input/output row counts as a pipeline assertion.

### Q5. `left_semi` vs `left_anti` vs `inner` + `distinct`?
**Expected answer.** `left_semi` = "left rows that have at least one match", returning only left columns and
never duplicating rows — cheaper and safer than `inner` + `dropDuplicates`. `left_anti` = "left rows with no
match", the correct way to find new/missing keys. Both stop after the first match, so they're the right tool
for existence checks.

### Q6. Rows with NULL join keys — what happens and what do you do?
**Expected answer.** In an inner/left join they never match, so they fall out (inner) or come through with
NULLs (left). If NULLs are 1% of the fact table that's silent data loss in an inner join. Options:
filter them into a quarantine path explicitly, map them to a well-known "unknown" dimension member
(`-1` / `'UNKNOWN'`) — the standard dimensional-modelling answer — or use `eqNullSafe` if NULL genuinely
means "matches NULL". The wrong answer is not to notice.

### Q7. You must join a 5 TB fact to a 200 GB dimension. Plan?
**Expected answer.** Neither broadcast nor naive SMJ is free. Steps: (1) reduce first — column-prune the
dimension to only the columns needed and filter it to the active subset; often 200 GB becomes 3 GB and
becomes broadcastable. (2) If not, check whether both sides can be **bucketed** on the join key so the
shuffle disappears on repeat runs. (3) Otherwise sort-merge with enough shuffle partitions to keep each
under ~200 MB, AQE on, and check for skew. (4) If the join is only used to filter, use `left_semi`.
(5) If it's a slowly-changing dimension used daily, pre-join into a wide silver table once instead of
joining in every downstream query.

### Q8. What is a range/non-equi join and how do you make it survive?
**Expected answer.** A join whose condition isn't equality (`a.ts BETWEEN b.start AND b.end`). Spark falls
back to broadcast-nested-loop or Cartesian — quadratic. Make it survive by adding an equality component so
it can hash-partition: bucket both sides into a coarse grain (e.g. `date` or an hour bucket) and join on
`bucket` equality *plus* the range predicate, which turns O(n·m) into O(n·m/buckets). Spark 3.x's
`spark.sql.join.preferRangeJoin` / range-join hints on Databricks do this with a bin size for you.

---

# Day 11 — Aggregations and windows in Spark

### Q1. `groupByKey` vs `reduceByKey` on RDDs — why is the answer still relevant with DataFrames?
**Expected answer.** `reduceByKey` combines map-side (partial aggregation before the shuffle), so it
shuffles one value per key per partition; `groupByKey` shuffles every raw value and can OOM on one hot key.
It's still relevant because the DataFrame equivalents behave the same way: `groupBy().agg(sum())` does
partial aggregation, but `groupBy().agg(collect_list())` is effectively a `groupByKey` — all values for a
key must fit in one executor's memory. That's the mental model to carry.

### Q2. `HashAggregate` vs `SortAggregate` and `ObjectHashAggregate` in a plan?
**Expected answer.** `HashAggregate` is the fast path: fixed-width mutable buffers in a Tungsten hash map,
spilling to sorted runs if memory runs out. `SortAggregate` is used when the aggregation buffer isn't
fixed-width/mutable (e.g. some imperative UDAFs), so it must sort first. `ObjectHashAggregate` handles
typed-object buffers like `collect_list`/`percentile_approx`. Seeing `SortAggregate` where you expected
`HashAggregate` is a hint you introduced a non-optimisable aggregate.

### Q3. `count(distinct x)` is slow. Why, and what are the options?
**Expected answer.** Exact distinct requires seeing every value for a key, so it's an extra
shuffle+dedup stage, and multiple `count(distinct)` on different columns multiply the work (Spark expands
the rows). Options: `approx_count_distinct(x, rsd)` (HyperLogLog, ~2% error, one pass, mergeable and
therefore *incrementally* aggregatable across days); pre-aggregate to a distinct grain first; or for
repeated daily reporting, store HLL sketches per day and merge them.

### Q4. `first`/`last` in an aggregation — what's the trap?
**Expected answer.** They're non-deterministic without an ordering: "first" means the first row the
executor happened to see, which changes between runs and breaks idempotency. Use `max_by(value, ts)` /
`min_by`, or a `row_number()` window with an explicit, tie-broken ORDER BY. Also note `first(col, ignoreNulls=True)`
is a separate concern.

### Q5. How do you compute multiple grains in one pass?
**Expected answer.** `GROUPING SETS`, `CUBE`, or `ROLLUP` — e.g.
`groupBy(...).agg(...)` with `GROUPING SETS ((country, category), (country), ())` computes all three
levels in a single shuffle, with `grouping_id()` telling you which level a row belongs to. The alternative
(three separate jobs unioned) reads and shuffles the data three times.

### Q6. Window function on a key where one value has 40% of rows — what happens?
**Expected answer.** The shuffle sends all 40% to one partition, one task sorts hundreds of millions of
rows, spills to disk, and either takes 100× the median task or OOMs. AQE's skew join handling does *not*
help windows. Fixes: (a) if the window is a simple aggregate, replace it with a `groupBy` + broadcast join
back; (b) two-stage salted aggregation for associative functions; (c) for `row_number`-style dedup, do a
partial dedup on a salted key first, then a final dedup on the real key — the second pass sees far fewer rows.

### Q7. `repartition` before a `groupBy` — does it help?
**Expected answer.** Usually no: the `groupBy` will shuffle anyway, so you've added a shuffle. It helps only
when the pre-aggregation stage itself is skewed or under-parallelised (e.g. 3 huge input files feeding an
expensive map-side computation). The right lever for the aggregate is `spark.sql.shuffle.partitions` /
AQE, not a manual repartition.

### Q8. What's the difference between `pivot` with and without an explicit value list?
**Expected answer.** `pivot("col")` without values runs an extra job to collect the distinct values first
(and errors past 10 000 by default). `pivot("col", ["a","b","c"])` skips that job and, importantly, makes
the output schema **stable across runs** — which matters because a pivot whose columns change day to day
breaks every downstream consumer.

---

# Day 12 — Shuffle and partitioning

### Q1. `repartition` vs `coalesce` — full trade-off.
**Expected answer.** `repartition(n)` is a full shuffle producing n evenly-sized partitions; it can go up
or down and it fixes skew. `coalesce(n)` merges existing partitions without a shuffle — cheap, but only
downward, and it produces uneven partitions. The critical gotcha: `coalesce` propagates *upstream* —
`df.map(expensive).coalesce(1)` runs the whole upstream computation with parallelism 1. If you need one
output file after heavy computation, use `repartition(1)` (paying a shuffle) or, better, write many files
and compact separately.

### Q2. When do you use `repartition(col)` vs `repartitionByRange(col)`?
**Expected answer.** `repartition(col)` hash-partitions — equal-ish partitions for uniform keys, and it
co-locates all rows of a key, which is what you want before a `partitionBy` write (one file per partition
value instead of N×M small files). `repartitionByRange(col)` samples the data and splits by ranges — use
it for a globally sorted output or when the key is ordinal and you want range-based file skipping (min/max
stats become useful). Note `repartitionByRange` is non-deterministic across runs because it samples.

### Q3. What is `spark.sql.shuffle.partitions` really controlling, and how do you size it?
**Expected answer.** The number of reduce tasks (and hence output partitions) after every shuffle. Default
200 is right for almost no job. Rule of thumb: aim for 128–200 MB of shuffle data per partition —
`partitions ≈ total_shuffle_bytes / 150 MB`, rounded to a multiple of total executor cores so the last wave
isn't half-empty. Too few → spill and OOM; too many → scheduling overhead and thousands of tiny files.
With AQE on, set it *high* and let `coalescePartitions` reduce it at runtime.

### Q4. Explain spill. How do you see it and what do you do?
**Expected answer.** When a task's aggregation or sort buffer exceeds its share of execution memory, Spark
sorts and writes the buffer to local disk, then merges. The Spark UI shows "Spill (Memory)" and
"Spill (Disk)" per stage/task. Some spill is fine; heavy spill means the partition is too big — increase
shuffle partitions, reduce per-task data (filter/prune earlier), fix skew, or give executors more memory
per core (fewer cores per executor with the same heap).

### Q5. Difference between partitioning *in memory* and partitioning *on disk* (`partitionBy`)?
**Expected answer.** In-memory partitions = units of parallelism during execution. `write.partitionBy(col)`
= a directory layout (`/order_date=2026-01-01/`) that lets readers do **partition pruning** — skipping whole
directories at plan time. They're independent: 200 in-memory partitions × 14 dates = up to 2 800 files
unless you `repartition("order_date")` before writing. Choose disk partition columns that are
low-cardinality and appear in downstream `WHERE` clauses — date is the classic; `customer_id` is the
classic mistake.

### Q6. How does Spark decide the number of partitions when reading files?
**Expected answer.** `maxSplitBytes = min(maxPartitionBytes (128 MB), max(openCostInBytes (4 MB),
totalBytes / defaultParallelism))`, then files are packed into splits of that size — but a file is never
split below its own boundary if the format isn't splittable. So: many small files → many tiny tasks (the
4 MB open cost dominates); one huge gzip file → one task, no parallelism at all. Parquet and ORC are
splittable per row group; snappy-Parquet is splittable, gzip-CSV is not.

### Q7. Why does `df.write.partitionBy("date")` sometimes produce thousands of files?
**Expected answer.** Because each in-memory partition writes its own file *per* date value it contains. With
200 shuffle partitions and 20 dates spread randomly, you get up to 4 000 files. Fix by
`repartition("date")` (or `repartition(n, "date")` for large dates) immediately before the write so each
date lives in one (or n) partition(s). Databricks' `maxRecordsPerFile` / optimized writes automate this.

### Q8. What does `spark.sql.adaptive.coalescePartitions` change about all of this?
**Expected answer.** After a shuffle, AQE looks at the real partition sizes and merges contiguous small
ones up to `advisoryPartitionSizeInBytes` (default 64 MB). This makes over-provisioning shuffle partitions
safe and largely removes the need to hand-tune the number per job. It doesn't help the *read* side
(small input files) and it doesn't split a large partition unless skew-join handling kicks in.
