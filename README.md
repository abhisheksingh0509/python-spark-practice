# 44-Day Big Data Interview Prep — Spark 4.x · Python · SQL (batch-focused)

Built for a senior data engineer (~10 yrs) who needs to get the *typing muscle* and the
*explain-it-out-loud muscle* back before interviews. Every day has three parts:

1. **Recall** — question bank with expected answers (`qa/`). Answer out loud first, then read.
2. **Code** — a runnable exercise with `TODO`s and a self-grading `check()` (`exercises/`).
3. **Review** — read the solution (`solutions/`), diff it against yours, note what you missed.

Everything runs locally on a laptop against a deliberately dirty ~1.7M-row retail dataset.
No cloud account needed.

---

## Setup (once)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m src.datagen
```

Verify:

```bash
python exercises/day01_python_core.py     # prints PASS/FAIL per task
```

Bigger data when you want real shuffle pain: `python -m src.datagen --scale 5`

## Daily routine (~90 min)

| Block | Time | What |
|---|---|---|
| Warm-up recall | 15 min | Read the day's questions in `qa/`, answer **out loud**, no peeking |
| Code | 50 min | `exercises/dayNN_*.py` — get every task to PASS |
| Review | 15 min | Diff against `solutions/`, then re-answer the 2 questions you fumbled |
| Log | 10 min | One line in `LOG.md`: what you missed, what to redrill |

Rule: if you can't explain *why* an answer is right in 3 sentences, it isn't learned yet.

---

## The 44-day plan

### Week 1 — Python & SQL foundations (get the fingers back)
| Day | Topic | Questions | Exercise |
|---|---|---|---|
| 1 | Python core: dicts, sets, comprehensions, sorting, `collections` | `qa/week1.md` | `exercises/day01_python_core.py` |
| 2 | Functions, closures, decorators, `itertools`, generators, memory | `qa/week1.md` | `exercises/day02_python_functional.py` |
| 3 | OOP, dataclasses, typing, exceptions, pytest | `qa/week1.md` | `exercises/day03_python_oop_testing.py` |
| 4 | Messy file parsing: CSV quoting, JSON lines, dates, streaming large files | `qa/week1.md` | `exercises/day04_parsing_files.py` |
| 5 | SQL fundamentals: join semantics, NULLs, GROUP BY, HAVING, set ops | `qa/week1.md` | `exercises/day05_sql_fundamentals.py` |
| 6 | SQL window functions: ranking, running totals, LAG/LEAD, gaps & islands | `qa/week1.md` | `exercises/day06_sql_windows.py` |

### Week 2 — Spark core & internals
| Day | Topic | Questions | Exercise |
|---|---|---|---|
| 7 | Architecture: driver/executor, job→stage→task, lazy eval, DAG | `qa/week2.md` | `exercises/day07_spark_anatomy.py` |
| 8 | RDD vs DataFrame, Catalyst, Tungsten, AQE, `explain()` reading | `qa/week2.md` | `exercises/day08_catalyst_plans.py` |
| 9 | DataFrame API: schemas, nulls, conditionals, dates, structs/arrays | `qa/week2.md` | `exercises/day09_dataframe_api.py` |
| 10 | Joins: broadcast vs SMJ vs SHJ, null keys, anti/semi joins | `qa/week2.md` | `exercises/day10_joins.py` |
| 11 | Aggregations & Spark window functions, `groupBy` vs `reduceByKey` | `qa/week2.md` | `exercises/day11_aggregations.py` |
| 12 | Shuffle: what moves, partitioning, `repartition` vs `coalesce` | `qa/week2.md` | `exercises/day12_shuffle_partitioning.py` |

### Week 3 — Performance & production Spark
| Day | Topic | Questions | Exercise |
|---|---|---|---|
| 13 | Skew: detect, salt, AQE skew join, broadcast-the-small-side | `qa/week3.md` | `exercises/day13_skew.py` |
| 14 | File formats: Parquet internals, predicate pushdown, partition pruning | `qa/week3.md` | `exercises/day14_formats_pushdown.py` |
| 15 | Small files, compaction, bucketing, partition-column design | `qa/week3.md` | `exercises/day15_small_files_bucketing.py` |
| 16 | Cache/persist, checkpoint, broadcast vars, accumulators, re-computation | `qa/week3.md` | `exercises/day16_caching.py` |
| 17 | Memory model, executor sizing, spill, OOM triage, GC | `qa/week3.md` | `exercises/day17_memory_sizing.py` |
| 18 | End-to-end tuning: read the Spark UI, fix a slow job, measure the win | `qa/week3.md` | `exercises/day18_tuning_lab.py` |

### Week 4 — Data engineering patterns (the actual job)
| Day | Topic | Questions | Exercise |
|---|---|---|---|
| 19 | Incremental ingestion, high-water marks, CDC, MERGE/upsert | `qa/week4.md` | `exercises/day19_incremental_cdc.py` |
| 20 | SCD Type 1 & Type 2 built by hand in Spark | `qa/week4.md` | `exercises/day20_scd2.py` |
| 21 | Dedup, idempotency, restartability, exactly-once batch semantics | `qa/week4.md` | `exercises/day21_idempotency.py` |
| 22 | Data quality gates, schema evolution, contracts, quarantine | `qa/week4.md` | `exercises/day22_data_quality.py` |
| 23 | Delta/Iceberg/Hudi: ACID, time travel, compaction, vacuum, metadata | `qa/week4.md` | `exercises/day23_table_formats.py` |
| 24 | Advanced SQL for analytics + Spark SQL: UDF vs built-in vs pandas UDF | `qa/week4.md` | `exercises/day24_advanced_sql_udf.py` |

### Week 5 — System design, ops & mock rounds
| Day | Topic | Material |
|---|---|---|
| 25 | **Design 1**: batch lakehouse ingestion platform (bronze/silver/gold) | `system_design/01_lakehouse_ingestion.md` |
| 26 | **Design 2**: daily aggregates with late data, backfills, reprocessing | `system_design/02_daily_agg_late_data.md` |
| 27 | **Design 3**: 10 TB/day join + dedup at scale, and the cost conversation | `system_design/03_tenTB_join_dedup.md` |
| 28 | Orchestration: Airflow patterns, backfills, SLAs, alerting, lineage | `system_design/04_orchestration_ops.md` |
| 29 | Ecosystem tidbits: YARN/K8s, EMR/Databricks/Glue, cost, security, governance | `qa/week5.md` |
| 30 | **Mock round**: 1 coding + 1 Spark deep-dive + 1 SQL + 1 design + STAR stories | `qa/week5.md`, `system_design/05_mock_round.md` |

### Week 6 — Spark 4.x Modern Architecture & Extensions
| Day | Topic | Questions | Exercise |
|---|---|---|---|
| 31 | Spark Connect: Decoupled client-server gRPC architecture | `qa/week6.md` | `exercises/day31_spark_connect.py` |
| 32 | Spark Connect Monitoring: Observability, operation IDs & metrics | `qa/week6.md` | `exercises/day32_connect_monitoring.py` |
| 33 | Project Feather: Small-data & single-node execution acceleration | `qa/week6.md` | `exercises/day33_project_feather.py` |
| 34 | Arrow UDF & UDTF: Vectorized table functions & boundary elimination | `qa/week6.md` | `exercises/day34_arrow_udf_udtf.py` |
| 35 | Zero-Copy Interop: Spark 4.0 ↔ Polars ↔ DuckDB via Arrow | `qa/week6.md` | `exercises/day35_zero_copy_interop.py` |
| 36 | Declarative Pipelines (SDP): Materialized views, streaming tables & DAG | `qa/week6.md` | `exercises/day36_declarative_pipelines.py` |
| 37 | Auto CDC: Declarative SCD Type 1 & Type 2 (`apply_changes`) | `qa/week6.md` | `exercises/day37_auto_cdc.py` |
| 38 | Pipeline Shuffle: Concurrent stage scheduling & non-blocking barriers | `qa/week6.md` | `exercises/day38_pipeline_shuffle.py` |
| 39 | Custom Python Data Sources: Native Spark 4.0 DataSource API | `qa/week6.md` | `exercises/day39_custom_python_datasource.py` |
| 40 | DataSource V2 (DSv2): Storage pushdowns, pruning & custom metrics | `qa/week6.md` | `exercises/day40_datasource_v2.py` |
| 41 | JSON_TABLE & VARIANT: Native semi-structured SQL shredding | `qa/week6.md` | `exercises/day41_json_table.py` |
| 42 | Profiling, Diagnostics & Metric Mode: CBO cost plans & metrics | `qa/week6.md` | `exercises/day42_profiling_diagnostics.py` |
| 43 | DataFrame.zip: Positional alignment & arrays_zip | `qa/week6.md` | `exercises/day43_dataframe_zip.py` |
| 44 | **Capstone Pipeline**: End-to-end modern Spark 4.x lakehouse pipeline | `qa/week6.md` | `exercises/day44_capstone.py` |

---

## Repo layout

```
src/spark_utils.py     get_spark(), load(), register_views(), timed(), explain(),
                       executed_plan(), count_operator(), partition_sizes(), show_skew()
src/asserts.py         assert_* helpers + the check() PASS/FAIL harness
src/datagen.py         builds data/ — dirty on purpose (skew, dupes, nulls, small files)
conf/log4j2.properties quiet Spark logging (Spark 4 dumps 400 Scala frames by default)
conftest.py            session-scoped SparkSession fixture for pytest
data/                  customers/ products/ orders/ order_items/ events/ raw/ _scratch/
qa/week1..week6.md     question bank with expected answers (~225 questions)
exercises/             your workspace — TODOs + self-grading check() (Days 01-44)
solutions/             reference answers — open only after you've tried (Days 01-44)
system_design/         5 written case studies with the answer an interviewer wants
run_all_solutions.py   smoke-run every day; use it to confirm the repo is healthy
LOG.md                 your daily miss-list + the 5 STAR stories to rehearse
```

Useful commands:

```bash
python exercises/day13_skew.py                 # classic tuning practice
python exercises/day31_spark_connect.py        # Spark 4.3 feature practice
python solutions/day31_spark_connect.py        # reference answer with commentary
python exercises/day07_spark_anatomy.py --ui   # pause so you can open localhost:4040
pytest tests/ -q                               # the pytest example suite
python run_all_solutions.py                    # health check all 44 days
python -m src.datagen --scale 10               # 10x data when laptop-scale stops hurting
```

## The dataset

| Table | Rows (scale 1) | Notes |
|---|---|---|
| `customers` | 15,000 | 3 daily snapshots, attributes change between them → SCD2 source |
| `products` | 2,000 | small dimension → broadcast join candidate |
| `orders` | ~204,000 | partitioned by `order_date`, **2% duplicate `order_id`**, NULL amounts/customers, late `ingest_date` |
| `order_items` | 500,000 | 0.5% orphan `order_id` → referential-integrity practice |
| `events` | 1,000,000 | **40% of rows share one `customer_id`** → skew practice; written as 120 tiny files |
| `raw/suppliers.csv` | 500 | quoted delimiters, bad dates, ragged rows |
| `raw/tickets.json` | 400 | nested JSON lines, a few malformed |

Nothing here is clean. That is the point — every exercise is a defect you have actually
shipped a fix for at some point, restated as a 40-minute problem.
