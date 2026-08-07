# Design 1 — Batch ingestion platform for a lakehouse (Day 25)

> **The prompt.** "We have 40 source systems — Postgres and MySQL OLTP databases, a few SaaS APIs, and
> vendor files dropped on SFTP. Roughly 3 TB of new data a day. Business wants everything queryable in
> the warehouse by 07:00 each morning. Design the ingestion platform."

Time-box: 5 min clarifying, 12 min design, 8 min hard parts.

---

## 1. Clarify first (say these out loud)

- **Volume & shape**: 3 TB/day total — is that one table or 4 000? (Answer matters: 4 000 small tables is a
  *metadata and orchestration* problem; one 3 TB table is a *compute* problem.) Assume ~2 000 tables,
  a long tail of small ones and ~10 that are >100 GB/day.
- **Mutability**: are source rows updated in place, or append-only? Do we need deletes? (Assume OLTP tables
  are mutable with hard deletes — this drives CDC vs snapshot.)
- **Freshness**: 07:00 SLA with data as of end-of-day. So this is genuinely batch. Confirm nobody needs
  intra-day, or carve those few tables out.
- **Retention & replay**: how far back must we be able to reprocess? Assume 2 years raw, 5 years curated.
- **Consumers**: BI (dbt/Trino/warehouse), a feature store, and ad-hoc analysts.
- **Compliance**: PII present? GDPR deletes? Assume yes for customer tables.

## 2. Architecture

```
                   ┌──────────── ingestion ────────────┐
Postgres/MySQL ──▶ Debezium CDC ──▶ Kafka ──┐
SaaS APIs      ──▶ scheduled extractors ────┼──▶  LANDING (raw bytes, immutable, dated)
SFTP files     ──▶ file watcher/sensor  ────┘            s3://lake/landing/<source>/<table>/dt=YYYY-MM-DD/

                                                  ▼  Spark, schema-on-read, no business logic
                                            BRONZE   append-only, exactly as received + ingest metadata
                                                     (Delta/Iceberg, partitioned by ingest_date)
                                                  ▼  Spark: parse, type, dedup, DQ gate, MERGE
                                            SILVER   one row per business key, current state (or SCD2)
                                                     partitioned by a business date, clustered by join key
                                                  ▼  Spark/dbt: conformed dims + facts, aggregates
                                            GOLD     star schemas, marts, feature tables
                                                  ▼
                                            SERVING  warehouse / Trino / feature store
```

**Why three layers and not two:** bronze exists so that *any* silver/gold bug is fixable by reprocessing
without re-extracting from the source system — which is the expensive, rate-limited, DBA-annoying part.
Landing (raw bytes) exists separately from bronze so that even a *parsing* bug is recoverable.

## 3. Per-source-type ingestion strategy

| Source type | Strategy | Why |
|---|---|---|
| OLTP, large & mutable | Log-based CDC (Debezium → Kafka → hourly micro-batch to bronze) | No load on the source, captures deletes, ordered by LSN |
| OLTP, small (<5 GB) | Nightly full snapshot | Simpler than CDC; reconciliation is free |
| OLTP, large & append-only | Incremental by watermark with a 15-min safety lap | Cheap; overlap is absorbed by idempotent merge |
| SaaS API | Paginated incremental extract, checkpointed cursor | Rate limits force incremental; store the raw JSON |
| SFTP files | File-arrival sensor + manifest of processed files | Idempotency comes from the processed-file manifest |

**Metadata-driven, not code-per-table.** 2 000 tables must not mean 2 000 scripts. One config entry per
table — source, mode, keys, watermark column, partition column, SCD type, DQ rules, SLA — in a registry
table, and one parameterised Spark job plus a dynamically generated Airflow DAG. This is the single most
important thing to say in this interview; hand-written per-table pipelines is the failure mode they're
probing for.

## 4. Storage decisions

- **Format**: Parquet + Iceberg (engine-neutral; hidden partitioning; partition evolution). Delta if the
  shop is Databricks-centric.
- **Partitioning**: bronze by `ingest_date`; silver by the business date that consumers filter on
  (`order_date`), *not* by ingest date. Target ≥1 GB per partition; small tables get no partitioning at all.
- **File size**: target 256 MB–1 GB; `repartition(partition_col)` before write plus `maxRecordsPerFile`;
  scheduled `OPTIMIZE`/`rewriteDataFiles` on the last 7 days, and a weekly pass on older partitions.
- **Clustering**: Z-order/sort silver fact tables on the highest-selectivity join/filter column
  (`customer_id`) so data skipping works.
- **Compression**: zstd.

## 5. Compute & orchestration

- Spark on ephemeral job clusters (EMR/Databricks jobs), sized per workload class: a "small table" pool
  running many tables per cluster (starting a cluster per 2 GB table is absurd — batch them), and dedicated
  clusters for the ~10 large tables.
- Spot/preemptible executors with on-demand drivers → 50–80% compute saving; batch is retry-tolerant.
- Airflow: one DAG per source system (blast-radius isolation), dynamically generated from the registry;
  task per table; a `wait_for` sensor for late file drops with a hard timeout that alerts rather than hangs.
- Schedule smoothing: stagger source start times instead of 2 000 tasks firing at 00:00.

## 6. The hard parts (spend your time here)

**Late & out-of-order data.** Reprocess a rolling 3-day window of silver every night rather than only
yesterday. Anything later than the SLA window goes through an explicit exception path with an alert.

**Idempotency.** Every table's write is either a partition overwrite or a MERGE on the business key with an
`updated_at >` guard. Reruns and overlapping backfills are therefore safe. Bronze appends carry a
`batch_id` so a bad batch can be surgically removed.

**Schema evolution.** Contract check at bronze→silver: additive changes auto-apply and emit a schema-change
event; breaking changes (type narrowing, dropped column, renamed key) fail the table's task, quarantine the
batch, and page the owner — one table failing must not fail the DAG for the other 1 999.

**Deletes / GDPR.** CDC deletes become soft deletes in silver (`is_deleted`, `deleted_at`) so downstream can
reconcile; hard deletion for right-to-be-forgotten is a separate quarterly job doing `DELETE` + `VACUUM`
across a registry of PII tables, with retention windows short enough to actually purge time-travel copies.

**Data quality gates.** Between bronze and silver: row-count vs rolling baseline, PK uniqueness, null rates,
referential integrity, freshness. Failures quarantine rows (row-local) or block publication (structural).
Publish the DQ result as a first-class dataset so consumers can see it.

**Backfill.** Same code path, parameterised by date range, run on a separate cluster and writing to a shadow
table for the largest ones, then swapped. Concurrency-limited so a 2-year backfill can't starve the daily run.

**Reconciliation.** Weekly row-count and key-measure comparison against the source system per table; a
drift report, not a silent assumption.

## 7. Cost

Dominant term is Spark compute on the ~10 large tables. Levers: spot instances; don't re-read history
(incremental + partition pruning); batch the small tables onto shared clusters; lifecycle-expire landing
after 90 days (bronze is the real replay layer); expire snapshots after 30 days.

## 8. Trade-offs / what changes at 10×

- CDC everywhere is *not* right — it's a real operational burden per source. Snapshot the small stuff.
- Three layers cost storage (~2.5× raw). Justified by replay; I'd lifecycle landing aggressively.
- At 30 TB/day: the metastore/catalog and file listing become the bottleneck before compute does — Iceberg's
  manifest metadata and partition-level planning matter more; consider splitting the platform per domain
  (data mesh) so one team isn't the bottleneck for 40 sources.

## What the interviewer is scoring

Metadata-driven design over per-table code · bronze/silver/gold with a clear replay boundary · idempotent
writes named explicitly · late data and schema drift handled, not hand-waved · one table's failure isolated ·
cost mentioned unprompted · you asked about mutability and deletes before designing.
