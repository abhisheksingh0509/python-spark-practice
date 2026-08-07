# Week 1 — Python & SQL foundations

Answer out loud before reading the answer. If you can't defend it in 3 sentences, redrill it.

---

# Day 1 — Python core data structures

### Q1. When do you reach for a `set` over a `list`, and what does it cost you?
**Expected answer.** `set` gives O(1) average membership tests and dedup; `list` membership is O(n).
For a 1M-row lookup key, `if k in some_list` inside a loop is O(n·m) and is the single most common
reason a "slow Python script" is slow. Costs: no ordering guarantee, elements must be hashable, and
higher per-element memory (~4× a list of the same items). If I need dedup *and* insertion order,
`dict.fromkeys(items)` preserves order and is still O(n).

### Q2. `dict` vs `collections.defaultdict` vs `Counter` vs `dict.setdefault` — pick one for a word count and justify.
**Expected answer.** `Counter(words)` — it's C-level, one line, and gives `most_common(n)` free.
`defaultdict(int)` is the right choice when the accumulation is more than a bump (appending to lists,
nested dicts). `setdefault` allocates the default *on every call* even when the key exists, so it's the
worst of the three in a hot loop. Plain `dict` + `try/except KeyError` wins only when misses are rare.

### Q3. What's the difference between a shallow and a deep copy, and where has it bitten you?
**Expected answer.** `copy.copy` / `list(x)` / `x[:]` copy the outer container but share the inner
objects; `copy.deepcopy` recurses. The classic bug: a config dict copied shallowly, then a nested
`{"spark": {...}}` mutated per-job, silently changing every other job's config. Related trap:
mutable default arguments (`def f(acc=[])`) — the default is created once at function definition, so
state leaks across calls. Use `acc=None` then `acc = acc or []`.

### Q4. Sort a list of dicts by two keys, one ascending and one descending. How?
**Expected answer.** Python's sort is stable, so sort by the *secondary* key first, then the primary:
```python
rows.sort(key=lambda r: r["name"])            # secondary, asc
rows.sort(key=lambda r: r["amount"], reverse=True)  # primary, desc
```
Or in one pass when the desc key is numeric: `key=lambda r: (-r["amount"], r["name"])`.
`functools.cmp_to_key` exists but is slow — mention it only as the fallback for non-numeric mixed
directions.

### Q5. What does "hashable" mean and why can't a list be a dict key?
**Expected answer.** Hashable = has a `__hash__` that never changes for the object's lifetime and an
`__eq__` consistent with it. Lists are mutable, so their hash would change after mutation and the dict
would lose the entry in its bucket. Use a `tuple` (or `frozenset`) as a composite key. Practical DE
angle: a composite natural key like `(customer_id, order_date)` as a tuple key is the standard way to
build an in-memory lookup for a small dimension.

### Q6. `is` vs `==`. Why does `a is b` sometimes return True for small ints?
**Expected answer.** `==` compares value, `is` compares identity. CPython interns small integers
(−5..256) and some short strings, so `a is b` can be True by accident. Never use `is` for value
comparison — only for `None`, `True`, `False`, and sentinel objects.

### Q7. Explain the time complexity of `list.insert(0, x)` vs `collections.deque.appendleft(x)`.
**Expected answer.** `list.insert(0, x)` is O(n) — every element shifts. `deque.appendleft` is O(1)
because deque is a doubly-linked list of blocks. If you're building a queue or a sliding window,
deque. If you need random indexing, list.

### Q8. What's wrong with `for i in range(len(rows)): rows[i]...` and how do you write it idiomatically?
**Expected answer.** It's a C-style loop that hides intent and breaks on non-sequences. Use
`for row in rows`, `for i, row in enumerate(rows)` when the index matters, `zip(a, b)` for parallel
iteration, and `zip(rows, rows[1:])` for pairwise (or `itertools.pairwise`).

---

# Day 2 — Functions, closures, decorators, generators

### Q1. What is a generator and when does it matter in a data pipeline?
**Expected answer.** A function with `yield` that returns a lazy iterator producing values one at a
time, holding only the current item in memory. It matters whenever the input doesn't fit in RAM: read
a 40 GB file line by line, transform, write out, with constant memory. The trade-off: single pass only
(you can't re-iterate or `len()` it), and no random access.

### Q2. Difference between a generator expression and a list comprehension?
**Expected answer.** `[x*2 for x in it]` materialises the whole list. `(x*2 for x in it)` builds a
generator that yields lazily. Use the genexp when feeding an aggregate (`sum(...)`, `any(...)`,
`max(...)`) or another pipeline stage; use the list when you need it more than once or need indexing.

### Q3. Write a decorator that retries a function 3 times with exponential backoff.
**Expected answer.**
```python
import functools, time

def retry(times=3, base=1.0, exceptions=(Exception,)):
    def deco(fn):
        @functools.wraps(fn)                # preserves __name__/__doc__/signature
        def wrapper(*args, **kwargs):
            for attempt in range(times):
                try:
                    return fn(*args, **kwargs)
                except exceptions:
                    if attempt == times - 1:
                        raise
                    time.sleep(base * 2 ** attempt)
        return wrapper
    return deco
```
Points they want: the three-level nesting (args → fn → wrapper), `functools.wraps`, re-raising on the
final attempt rather than swallowing, and narrowing the caught exception type.

### Q4. What is a closure and what's the late-binding gotcha?
**Expected answer.** A closure is a nested function that captures variables from the enclosing scope
by *reference*, not by value. The gotcha:
```python
fns = [lambda: i for i in range(3)]   # all three return 2
fns = [lambda i=i: i for i in range(3)]  # fix: bind at definition time
```
Same bug appears when building a list of Spark column expressions in a loop.

### Q5. `map`/`filter` vs comprehensions — which and why?
**Expected answer.** Comprehensions, almost always: clearer and usually faster than `map` with a
`lambda` (no per-element Python call). `map` wins only when the function is already a C builtin
(`map(int, tokens)`). In a Spark context this matters more: `rdd.map(python_fn)` pays serialisation +
a Python interpreter round-trip per row, which is why you prefer built-in DataFrame functions.

### Q6. Explain `*args`, `**kwargs`, and keyword-only arguments.
**Expected answer.** `*args` collects extra positionals into a tuple, `**kwargs` extra keywords into a
dict. Anything after a bare `*` in the signature is keyword-only: `def load(path, *, mode="overwrite")`
forces callers to write `mode=`, which prevents the classic `load(path, True)` mystery-boolean bug.
Positional-only params go before `/`.

### Q7. What does `itertools.groupby` require that `SQL GROUP BY` does not?
**Expected answer.** Sorted input. `itertools.groupby` only groups *consecutive* equal keys, so you
must `sorted(rows, key=k)` first or you get fragmented groups. This is exactly the same contract as a
sort-merge aggregation in Spark, which is a nice bridge to make out loud.

### Q8. How do you process a 50 GB gzipped CSV on a 16 GB laptop, in pure Python?
**Expected answer.** Stream it: `gzip.open(path, "rt")` → iterate lines → `csv.reader` on the file
object (never `.read()` or `.readlines()`) → accumulate only bounded state (a `Counter`, a running sum,
a top-N heap via `heapq.nlargest`). If you need a full sort, do an external merge sort: chunk to sorted
temp files, then `heapq.merge` them. Mention that in practice you'd push this to Spark/DuckDB, but the
streaming discipline is the answer they want.

---

# Day 3 — OOP, dataclasses, typing, testing

### Q1. When do you use a `dataclass` over a plain class or a dict?
**Expected answer.** `@dataclass` when the object is mostly *data with a fixed shape*: it generates
`__init__`, `__repr__`, `__eq__` for free, gives you real attribute names (typos raise instead of
silently returning None like `dict.get`), and documents the schema. `frozen=True` makes it hashable and
safe as a dict key or in a set. Use a plain class when behaviour dominates; use a dict only for genuinely
dynamic keys. In pipelines: config objects, table specs, job parameters → dataclass.

### Q2. `@staticmethod` vs `@classmethod` vs instance method?
**Expected answer.** Instance method takes `self`, operates on one object. `@classmethod` takes `cls` —
the standard use is an alternative constructor (`TableSpec.from_yaml(path)`) that still works correctly
for subclasses. `@staticmethod` takes neither — it's a namespaced function, used for a pure helper that
logically belongs to the class.

### Q3. What does `__slots__` do?
**Expected answer.** Replaces the per-instance `__dict__` with a fixed array of attributes: less memory
(often 40–50% for small objects) and slightly faster attribute access, at the cost of no dynamic
attributes and more care with multiple inheritance. Relevant when you hold millions of small objects in
driver memory.

### Q4. Explain the difference between `Exception`, a bare `except:`, and `except Exception as e: raise`.
**Expected answer.** Bare `except:` also catches `KeyboardInterrupt` and `SystemExit` — never use it.
`except Exception` catches application errors. Swallowing (`except Exception: pass`) is how pipelines
silently produce empty tables; either handle it meaningfully, or log and `raise` (bare `raise`
preserves the traceback), or `raise CustomError(...) from e` to keep the cause chain.

### Q5. What makes a good unit test for a transformation function?
**Expected answer.** It tests behaviour, not implementation: given a small fixture input with the *edge
cases baked in* (null key, duplicate, boundary date), assert the exact expected output. It's
deterministic (no `now()`, no random without a seed), fast, and independent of others. For Spark, that
means writing transforms as `def transform(df: DataFrame) -> DataFrame` — pure, no reads/writes inside —
so the test can pass a `spark.createDataFrame([...])` fixture. I/O lives in a thin `main()`.

### Q6. What are pytest fixtures and when do you use `scope="session"`?
**Expected answer.** Fixtures are dependency-injected setup, requested by parameter name. A
SparkSession costs 3–10 s to start, so it goes in a `scope="session"` fixture in `conftest.py` and is
shared by every test. Per-test data fixtures stay at default function scope so tests can't leak state
into each other.

### Q7. What does type hinting actually buy you if Python doesn't enforce it?
**Expected answer.** Static checking (mypy/pyright) catches whole classes of bugs before runtime,
editors autocomplete, and the signature documents intent — `def build(df: DataFrame, cols: list[str]) -> DataFrame`
tells a reviewer more than any docstring. It's not runtime validation; if I need that, `pydantic` or
explicit checks at the boundary.

### Q8. Mutable default argument — what happens and why?
**Expected answer.** Defaults are evaluated once, at function *definition*, so `def f(x, acc=[])`
shares one list across all calls and accumulates. Fix with `acc=None; acc = [] if acc is None else acc`.
This is the single most-asked Python gotcha; know it cold.

---

# Day 4 — Parsing messy files

### Q1. Why use the `csv` module instead of `line.split(",")`?
**Expected answer.** Because real CSV has quoted fields containing the delimiter, embedded newlines,
and escaped quotes (`""`). `csv.reader` implements RFC 4180 quoting; `split` corrupts every such row —
usually silently, shifting columns and poisoning downstream types. Same reason you set
`quote`/`escape`/`multiLine` on `spark.read.csv` rather than trusting defaults.

### Q2. `csv.reader` vs `csv.DictReader` — trade-off?
**Expected answer.** `DictReader` gives you name-based access (robust to column reordering) at the cost
of building a dict per row — measurably slower and more memory on tens of millions of rows.
`reader` + an explicit index map is the fast path. For big volumes I'd use neither and let
Spark/DuckDB/pyarrow do the parsing in native code.

### Q3. How do you parse dates that arrive in three different formats?
**Expected answer.** Try known formats in priority order with `datetime.strptime` in a small helper
returning `None` on total failure, and route failures to a quarantine/reject stream with the raw value
preserved. Never guess with `dateutil.parser` in a pipeline — it's slow and will happily read
`01/03/2024` as either March 1 or January 3 depending on locale assumptions. In Spark: `to_date(col, fmt)`
with `spark.sql.legacy.timeParserPolicy` left at CORRECTED so bad dates become NULL rather than being
silently coerced, plus a `coalesce(to_date(c,f1), to_date(c,f2))` chain.

### Q4. Naive vs aware datetimes — what's the rule?
**Expected answer.** Store and compute in UTC, aware (`datetime.now(timezone.utc)`), convert to local
only for display. Naive datetimes compared against aware ones raise `TypeError`; naive datetimes
silently compared against each other across timezones produce wrong results, which in a daily batch job
means rows landing in the wrong partition. In Spark, set `spark.sql.session.timeZone=UTC` explicitly —
the default is the JVM's local zone and it will differ between your laptop and the cluster.

### Q5. How do you read a JSON-lines file where ~1% of lines are malformed?
**Expected answer.** Read line by line, `json.loads` in a `try/except json.JSONDecodeError`, count and
write rejects to a quarantine file with line number and raw text. Never let one bad line kill a 40 GB
job, and never silently drop it — an unexplained row-count drop is worse than a failure. Spark
equivalent: `mode="PERMISSIVE"` with `columnNameOfCorruptRecord`, or `DROPMALFORMED`/`FAILFAST` depending
on the contract.

### Q6. What's the memory difference between `f.read()`, `f.readlines()`, and `for line in f`?
**Expected answer.** `read()` loads the whole file as one string; `readlines()` loads the whole file as
a list of strings (worse — per-string object overhead); `for line in f` is a buffered lazy iterator with
constant memory. Only the third one works on files bigger than RAM.

### Q7. How do you convert a messy CSV into a typed, partitioned Parquet dataset?
**Expected answer.** Parse and validate on the way in: define the target schema explicitly (never
`inferSchema` in production — it costs an extra pass and changes types between runs), cast with
`try_cast`-style semantics so failures become NULL plus a `_rejected_reason` column, split the frame into
clean and quarantine, write clean as Parquet partitioned by a low-cardinality date column, and record
row counts in/out. Parquet gives you columnar reads, typed storage, compression and predicate pushdown
downstream.

### Q8. Why is Parquet better than CSV for a data lake, in three points?
**Expected answer.** (1) Columnar — a query touching 3 of 60 columns reads ~5% of the bytes.
(2) Typed and self-describing — no re-inference, no string-to-number ambiguity, schema travels with the
file. (3) Compression + statistics — dictionary/RLE encoding plus per-row-group min/max stats enable
predicate pushdown and row-group skipping. CSV has none of this and can't be split reliably when
compressed with gzip.

---

# Day 5 — SQL fundamentals

### Q1. `WHERE` vs `HAVING` — and what does each do to performance?
**Expected answer.** `WHERE` filters rows before grouping, `HAVING` filters groups after aggregation.
Anything that *can* go in `WHERE` should, because it shrinks the input to the shuffle/aggregate. Only
predicates on aggregate results (`HAVING SUM(amount) > 1000`) belong in `HAVING`.

### Q2. LEFT JOIN then a `WHERE` on the right table's column — what happens?
**Expected answer.** It silently degrades into an INNER JOIN, because unmatched rows have NULL on the
right and `NULL = 'x'` is never true. If the predicate is meant to restrict the *join*, put it in the
`ON` clause; if it's meant to filter the *result*, keep it in `WHERE` but handle NULL explicitly
(`WHERE r.col = 'x' OR r.col IS NULL`). This is one of the most common real interview traps.

### Q3. Explain three-valued logic and `NOT IN` with NULLs.
**Expected answer.** SQL has TRUE/FALSE/UNKNOWN. Any comparison with NULL yields UNKNOWN, and `WHERE`
keeps only TRUE. So `x NOT IN (1, 2, NULL)` is never TRUE — it returns zero rows, no error. Use
`NOT EXISTS` (which is NULL-safe) or add `WHERE col IS NOT NULL` to the subquery. Also: `COUNT(*)`
counts rows, `COUNT(col)` skips NULLs, `SUM`/`AVG` ignore NULLs (so `AVG` of 3 values where 1 is NULL
divides by 2, not 3).

### Q4. Difference between `UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT`?
**Expected answer.** `UNION` dedups (implies a sort/shuffle — expensive); `UNION ALL` just concatenates
and is what you want ~90% of the time. `INTERSECT` returns rows in both, `EXCEPT`/`MINUS` rows in the
first not the second; both dedup by default. All require matching column counts and compatible types,
matched by position, not name — which is why in Spark I use `unionByName` to avoid silent column
misalignment.

### Q5. Find rows in A with no match in B — three ways, and which is best?
**Expected answer.**
```sql
-- 1. anti join via NOT EXISTS  (best: NULL-safe, usually the best plan)
SELECT a.* FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.id = a.id);
-- 2. LEFT JOIN ... IS NULL     (fine, and what many engines rewrite to)
SELECT a.* FROM a LEFT JOIN b ON a.id = b.id WHERE b.id IS NULL;
-- 3. NOT IN                    (dangerous: breaks if b.id has any NULL)
```
In Spark, `df_a.join(df_b, "id", "left_anti")` compiles to the same anti-join and avoids materialising
the wide joined row.

### Q6. What's the difference between a correlated and an uncorrelated subquery?
**Expected answer.** An uncorrelated subquery is evaluated once and reused. A correlated one references
the outer row, so conceptually it runs per outer row — modern optimisers usually decorrelate it into a
join or a windowed aggregate, but if they can't, it's O(n·m). If I see a correlated subquery in a slow
query, rewriting it as a join or a window function is the first thing I try.

### Q7. How do you find duplicates on a business key and keep the latest?
**Expected answer.**
```sql
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, ingest_ts DESC) AS rn
  FROM orders
) WHERE rn = 1;
```
Key detail: the ORDER BY needs a deterministic tiebreaker, otherwise the "winner" changes between runs
and your job is no longer idempotent. `QUALIFY rn = 1` is the shorter form on engines that support it
(Snowflake, BigQuery, Databricks SQL).

### Q8. Why is `SELECT *` a problem beyond style?
**Expected answer.** On columnar storage it defeats column pruning — you read every column off disk.
It also makes the query fragile to upstream schema changes (new column breaks an `INSERT INTO ... SELECT *`,
or silently changes downstream positions in a `UNION`). Name your columns.

---

# Day 6 — Window functions

### Q1. Explain `ROW_NUMBER` vs `RANK` vs `DENSE_RANK` on ties.
**Expected answer.** With values 100, 100, 90: `ROW_NUMBER` → 1,2,3 (arbitrary but unique);
`RANK` → 1,1,3 (gap after the tie); `DENSE_RANK` → 1,1,2 (no gap). Use ROW_NUMBER for dedup/pick-one,
RANK when "joint 1st, next is 3rd" is the business meaning, DENSE_RANK for "top 3 distinct values".

### Q2. What does `PARTITION BY` do, and how does it map to Spark execution?
**Expected answer.** It splits the result into independent windows; the function restarts per partition.
In Spark it becomes a `hash(partition_cols)` shuffle followed by a sort within each partition, then the
window operator. That means a window with a skewed `PARTITION BY` key has exactly the same skew problem
as a skewed join, and a window with *no* `PARTITION BY` forces every row into a single partition — one
task, one core, and an OOM on any real volume.

### Q3. Running total: write it, and explain the frame.
**Expected answer.**
```sql
SUM(amount) OVER (PARTITION BY customer_id ORDER BY order_date
                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
```
Without an explicit frame, `ORDER BY` defaults to `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`,
which includes *all peer rows with the same order value* — so two orders on the same date both get the
day's full total. `ROWS` counts physical rows, `RANGE` counts value peers. Knowing this distinction is
the mark of someone who has actually debugged a wrong running total.

### Q4. `LAG`/`LEAD` — give a real use case.
**Expected answer.** Day-over-day delta and gap detection: `order_date - LAG(order_date) OVER (PARTITION BY
customer_id ORDER BY order_date)` gives days-since-last-order, which feeds churn features and
"first purchase in 90 days" reactivation logic. Also used to detect state changes for SCD2:
compare each attribute to its `LAG` and emit a new version only when something actually changed.

### Q5. Solve "gaps and islands": find consecutive-day login streaks per user.
**Expected answer.** The classic trick — subtract a row number from the date to get a constant group key
per streak:
```sql
SELECT user_id, MIN(d) AS streak_start, MAX(d) AS streak_end, COUNT(*) AS len
FROM (
  SELECT user_id, d,
         DATE_SUB(d, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY d)) AS grp
  FROM (SELECT DISTINCT user_id, event_date AS d FROM events)
) GROUP BY user_id, grp;
```
The `DISTINCT` matters — duplicate days break the arithmetic.

### Q6. Top-N per group — two approaches, and when does each win?
**Expected answer.** `ROW_NUMBER()` in a subquery filtered to `rn <= N` is the general answer. A
correlated `LATERAL`/`CROSS APPLY` with `LIMIT N` can be much faster on an indexed OLTP database because
it stops early per group. In Spark there's no index, so the window approach is standard; if N is small
and groups are many, an aggregate with a bounded `collect_list` + `slice`, or `max_by`/`min_by` for N=1,
avoids the full sort.

### Q7. Can you use a window function in a `WHERE` clause? Why not?
**Expected answer.** No — windows are evaluated after `WHERE`/`GROUP BY`/`HAVING`, in the SELECT phase.
You must wrap it in a subquery/CTE and filter outside, or use `QUALIFY` where supported. The logical
processing order (FROM → WHERE → GROUP BY → HAVING → **window** → SELECT → DISTINCT → ORDER BY → LIMIT)
is worth being able to recite.

### Q8. What's the performance cost of five window functions with different `PARTITION BY` clauses?
**Expected answer.** Each distinct `PARTITION BY`/`ORDER BY` combination needs its own shuffle+sort, so
five different specs ≈ five shuffles. Windows that share the same spec are computed in one pass.
So the optimisation is to align window specs where the business logic allows, and to filter/aggregate
before the window rather than after.
