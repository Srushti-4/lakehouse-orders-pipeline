# Retail Orders Lakehouse on Databricks

[![ci](https://github.com/Srushti-4/lakehouse-orders-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Srushti-4/lakehouse-orders-pipeline/actions/workflows/ci.yml)

An end-to-end **medallion lakehouse** for e-commerce orders, built twice on purpose:

1. **By hand** - notebooks with **Auto Loader**, `foreachBatch` and Delta **MERGE** (including **SCD Type 2**),
   run as a Databricks Job;
2. **Declaratively** - the same pipeline as a **Lakeflow Declarative Pipeline (Delta Live Tables)** with
   expectations and `APPLY CHANGES` (AUTO CDC).

Both share one tested Python package for data-quality rules and business logic, and both deploy with a
**Databricks Asset Bundle** on serverless compute (works on Databricks Free Edition). One job runs both
versions on the same files and checks that their gold tables are identical.

On top of the medallion layers: **GDPR erasure** (hashed registry, deletes in every layer, purge + VACUUM),
a **schema change** mid-stream, **incremental gold** from the change data feed, a **run-metrics table with a
quality gate**, **Unity Catalog governance** (column mask, row filter, PII tags), **file-arrival triggers,
failure emails and a freshness check**, liquid clustering, an **AI/BI dashboard**, and a **benchmark** at
3 million orders.

```mermaid
flowchart LR
  G[Generator<br/>1 batch = 1 day] -->|JSON / CSV files| L[(Landing volume)]
  L -->|Auto Loader| B[Bronze<br/>bronze_orders<br/>bronze_customers<br/>bronze_deletions]
  B -->|erasure requests| R[(gdpr_deleted_customers<br/>hashed ids)]
  R -.->|delete in every layer| S1
  B -->|clean + rules| Q[(Quarantine<br/>with broken rule names)]
  B -->|dedupe + MERGE| S1[silver_orders<br/>latest status]
  B -->|SCD Type 2 MERGE| S2[dim_customer<br/>full history]
  S1 --> G1[gold_daily_city_sales<br/>city at order time]
  S2 --> G1
  S1 --> G2[gold_customer_value]
  S2 --> G2
  S1 -.->|change data feed| G1
  G1 --> M[(pipeline_runs<br/>metrics + quality gate)]
```

## What it handles

The generator produces one day of data per batch, with the problems real pipelines get:

| Problem in the source | How the pipeline handles it |
|---|---|
| Same order event sent twice | Deduplicated (`ROW_NUMBER` per `order_id`, newest `updated_at`) before MERGE |
| Status updates (placed → shipped → delivered / cancelled) | MERGE on `order_id`, update only when the event is newer - status never rolls back |
| Late orders (placed two days earlier) | Land in the right day: gold groups by order time, not load time |
| Bad records (no id, zero quantity, unknown status, `not-a-date`) | `try_cast` turns bad values into NULLs; rows breaking a rule go to a **quarantine** table listing the rules they broke - the load never fails |
| Customer moves city | **SCD Type 2**: the current row is closed (`end_ts`, `is_current = false`) and a new version added |
| Unchanged re-send, stale out-of-order customer update | Ignored - no duplicate versions, old data never overwrites new |
| Re-running a job or replaying a file | Safe: Auto Loader and stream checkpoints skip processed files; MERGEs are idempotent |
| New source column (`coupon_code` from day 3) | Auto Loader `addNewColumns` evolves bronze (the task retry restarts the stream); silver has a fixed contract where `coupon_code` is NULL for older files; other unknown columns are reported in `pipeline_runs` |
| A customer asks to be erased (day 4) | Hash goes to `gdpr_deleted_customers`; the customer is deleted from bronze, silver, quarantine and gold, filtered from late or replayed data, then `REORG ... PURGE` + `VACUUM` remove the old files |
| Too many bad rows, or gold that doesn't add up | Each run writes a row to `pipeline_runs`; the job fails if over 5% of a batch is quarantined or reconciliation fails |
| Gold rebuilt from scratch every day | Incremental: the silver change data feed says which dates and customers changed; only those are recomputed and MERGEd |

**Point-in-time join.** `gold_daily_city_sales` joins each order to the customer version that was valid
*when the order was placed* (`order_ts` between `start_ts` and `end_ts`), so June revenue stays in Pune
even after the customer moves to Mumbai.

**Reconciliation and the quality gate.** Every run appends to `pipeline_runs`: rows per layer, quarantine rate
and the most-broken rule, unexpected source columns, erased customers, how many gold dates and customers were
recomputed, and whether gold reconciles with silver. The job fails (after logging the row) if more than
`max_quarantine_rate` (default 5%) of the batch was quarantined, or gold revenue / order counts don't match
silver, or a customer has two current rows.

**Incremental gold, when it pays.** Both silver tables keep a Delta **change data feed**. The gold step reads
the changes since its last run; for each gold table it either rebuilds (when over 5% of its keys changed - the
benchmark showed that is faster) or recomputes only: the dates and customers of changed or deleted orders, and - for a new
customer version starting at time S - that customer and the dates of their orders placed at or after S (only
those can switch city). One `MERGE ... WHEN NOT MATCHED BY SOURCE ... DELETE` per gold table replaces exactly
those rows. The test checks the result equals a full rebuild.

**Erasure is physical, not just logical.** A DELETE hides rows from the current version, but time travel can
still read older versions, and with deletion vectors (the Databricks default) the rows stay inside the files.
`purge_erased_files` runs `REORG TABLE ... APPLY (PURGE)` and `VACUUM`; the end-to-end test shows time travel
to the old version fails afterwards.

**Governance (Unity Catalog).** Notebook `05_governance` applies:
- a **column mask** `mask_name` on customer names - real names for the pipeline's identity and `pii_readers`,
  `C***` for everyone else;
- a **row filter** `city_filter` on the gold tables - `lakehouse_admins` see all cities, regional analyst groups
  only the cities mapped to them in the `region_access` table (access changes are a row insert, not a deploy);
- **tags** `pii = identifier | name` on the customer columns.

The policy SQL is generated in `lakehouse/governance.py` and its logic is unit-tested on local Spark.

**Runs itself, and tells you when it breaks.** `generate_job` writes a day of files; their arrival starts
`lakehouse_job` (file-arrival trigger). The job emails its owner on any failure - including the quality gate.
A trigger can't notice files that never come, so `freshness_job` runs daily and fails if the newest file is
more than 24 hours old.

**Two versions, one answer.** Notebook `04_compare_with_lakeflow` compares the notebook and Lakeflow gold
tables row by row (`exceptAll` both ways) and fails the job if they differ.

## Layout

```
src/lakehouse/
  quality.py      data-quality rules (SQL expressions) - shared by notebooks and the Lakeflow pipeline
  transforms.py   parse, validate/quarantine, dedupe, point-in-time join, gold tables (pure DataFrame code)
  merge.py        Delta MERGE: idempotent order upsert, SCD Type 2 in one MERGE (both with change data feed)
  pipeline.py     the steps the notebooks run: bronze, erasure, silver, incremental gold, run metrics + gate
  generate.py     deterministic synthetic batches with planted problems, a schema change and an erasure request
  governance.py   Unity Catalog column mask, row filter and PII tags (SQL generated + unit-tested)
  monitoring.py   latest batch for triggered runs, freshness check
notebooks/        00 generate -> 01 bronze (Auto Loader) -> 02 silver (MERGE, erasure) -> 03 gold (incremental,
                  metrics, gate, clustering) -> 05 governance ; 04 compare with Lakeflow ; 06 freshness
scripts/          benchmark.py - 3M-order history: day's MERGE, incremental gold vs full rebuild
pipelines/        orders_pipeline.py - the Lakeflow / DLT version (expectations, APPLY CHANGES SCD1/SCD2)
dashboards/       lakehouse.lvdash.json - AI/BI dashboard: revenue by city, quarantine rate, gold work per run
databricks.yml    Asset Bundle: generate job, the file-triggered main job (both versions + comparison +
                  governance, failure emails), the daily freshness job, the pipeline, the dashboard
tests/            pytest on local Spark: transforms, generator, Delta MERGE / SCD2, end-to-end run
```

## SCD Type 2 in one MERGE

Each changed customer is fed into the MERGE twice: once with its key (matches the current row and closes
it) and once with a `NULL` merge key (never matches, so the new version is inserted):

```sql
MERGE INTO dim_customer t
USING (
  SELECT s.customer_id AS _merge_key, s.* FROM updates s
  UNION ALL
  SELECT NULL, s.* FROM updates s JOIN dim_customer t
    ON s.customer_id = t.customer_id AND t.is_current
  WHERE (NOT (t.city <=> s.city) OR ...) AND s.updated_at > t.start_ts
) s
ON t.customer_id = s._merge_key AND t.is_current
WHEN MATCHED AND (NOT (t.city <=> s.city) OR ...) AND s.updated_at > t.start_ts
  THEN UPDATE SET is_current = false, end_ts = s.updated_at
WHEN NOT MATCHED
  THEN INSERT (..., start_ts, end_ts, is_current) VALUES (..., s.updated_at, NULL, true)
```

The Lakeflow version gets the same result from `dlt.apply_changes(..., stored_as_scd_type=2)`. One
difference worth knowing: `APPLY CHANGES` slots an out-of-order record into history at its own time,
while the hand-written MERGE ignores anything older than the current version.

## Run it on Databricks (Free Edition works)

```bash
databricks auth login --host https://<your-workspace-url>
databricks bundle deploy -t free
databricks bundle run -t free generate_job --params batch=0
# the new files start lakehouse_job about a minute later (file-arrival trigger) - watch it under Jobs
databricks bundle run -t free generate_job --params batch=1     # moves, updates, late orders
databricks bundle run -t free generate_job --params batch=2     # coupon_code appears (schema change)
databricks bundle run -t free generate_job --params batch=3     # a GDPR erasure request
databricks bundle run -t free generate_job --params batch=4
```

`lakehouse_job` can also be started by hand: `databricks bundle run -t free lakehouse_job`. The `free` target
unpauses triggers and schedules (development mode pauses them) - so `freshness_job` will email you if you stop
generating data for a day; pause it in the Jobs UI if you don't want that.

Each job run also updates the Lakeflow pipeline (schema `lakehouse_dlt`) and compares the two. The dashboard
looks up the "Serverless Starter Warehouse"; pass `--var warehouse_id=<id>` if yours has another name.

Then query `workspace.lakehouse.dim_customer` (history per customer), `silver_orders_quarantine`
(`explode(_dq_failures)` shows which rules broke) and the gold tables. Use `-t dev` and the `main` catalog
on a regular workspace. `databricks bundle destroy -t free` removes the job and pipeline.

## Tests

```bash
pip install -r requirements-dev.txt -e .
pytest
```

The transforms and generator tests run on any machine with Java. The Delta MERGE and SCD Type 2 tests
need `delta-spark` and write local tables (they are skipped on Windows without Hadoop's `winutils.exe`);
GitHub Actions runs all of them on every push.

`tests/test_end_to_end.py` runs five days of generated data through bronze -> silver -> gold with the same
functions the notebooks call (`lakehouse.pipeline`), and checks the result against an independent
plain-Python model (`tests/reference.py`):

| Over 5 days | Rows |
|---|---|
| Raw orders landed | 855 |
| Removed by the erasure request (customer C013, day 4) | 11 |
| Quarantined (bad quantity, price, timestamp or status) | 20 |
| Orders in silver after dedup + MERGE of updates | 741 |
| ... of which carry the new `coupon_code` column | 254 |
| Customers / SCD2 rows (12 moved city) | 47 / 62 |

It also checks that:

- gold reconciles with silver, and **incremental gold equals a full rebuild**;
- stale customer updates never apply;
- the erased customer is in **no** table (only a hash in the registry), and after purge + VACUUM time travel
  can no longer read their old rows;
- every run logged a `pipeline_runs` row, passed the gate, and from day 2 on gold ran incrementally (the last
  day recomputed only some of the dates);
- **replaying a day leaves every table unchanged**, quarantine and bronze included.

Unit tests cover the gate (it fails at 12% quarantined), schema-drift detection and the table comparison
used against the Lakeflow version. The notebooks-vs-Lakeflow comparison, liquid clustering and the dashboard
run only on Databricks.

## Benchmark

`scripts/benchmark.py` builds a 3-million-order history (60 days x 50,000 orders, 500,000 customers, one file
per day as daily loads would leave it) and applies one new day - 50,000 new orders, 1,000 status updates and
200 customer moves - the way the pipeline does. Then it updates gold for that same change three ways. It runs
in CI after the tests (GitHub-hosted runner, 4 vCPU):

| Step | Time | Detail |
|---|---|---|
| Day's MERGE into silver_orders | 5.5 s | 50,000 inserted, 1,000 updated; **2 of 60 files rewritten** |
| SCD2 MERGE (200 moves) | 3.4 s | |
| Gold, forced incremental | 12.3 s | daily table 2.2 s (2 of 61 dates), customer table 5.7 s (50,628 of 500,000) |
| Gold, automatic choice | 8.7 s | daily: incremental (1.7 s); customer table: rebuilt (4.1 s) |
| Gold, full rebuild | 7.5 s | daily table 2.9 s, customer table 4.4 s |

All three give identical gold tables (checked on every run).

**What it shows.** The silver MERGE scales as it should: it rewrote only the files holding changed rows. For
gold, the right method depends on how much of a table a day touches: the daily table (2 of 61 dates changed)
is faster to update incrementally, while the customer table (10% of customers changed) is faster to rebuild.
So `build_gold` now chooses per table - incremental when at most `max_incremental_share` (5%) of its keys
changed, otherwise a rebuild - and logs the choice in `pipeline_runs`. At this size the automatic run is still
slightly slower overall than a plain rebuild, because finding what changed (reading the change feed, counting
keys) costs about 3 seconds; that cost is fixed, while a rebuild grows with history.

The first incremental version was 3x slower than a rebuild (32.5 s): it passed the 50,000 affected customers
as an `IN (...)` list and filtered dates in a way that couldn't skip files. Joining on a table of affected keys
and filtering on date ranges fixed that.

## Tech

PySpark · Delta Lake (MERGE, SCD Type 2) · Auto Loader · Structured Streaming (`availableNow`, `foreachBatch`) ·
Change data feed · liquid clustering · VACUUM / REORG PURGE ·
Lakeflow Declarative Pipelines / Delta Live Tables (expectations, APPLY CHANGES) · Unity Catalog (volumes) · AI/BI dashboards ·
Databricks Asset Bundles · Databricks Jobs · serverless · pytest · GitHub Actions
