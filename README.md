# Retail Orders Lakehouse on Databricks

[![ci](https://github.com/Srushti-4/lakehouse-orders-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Srushti-4/lakehouse-orders-pipeline/actions/workflows/ci.yml)

An end-to-end **medallion lakehouse** for e-commerce orders, built twice on purpose:

1. **By hand** - notebooks with **Auto Loader**, `foreachBatch` and Delta **MERGE** (including **SCD Type 2**),
   run as a Databricks Job;
2. **Declaratively** - the same pipeline as a **Lakeflow Declarative Pipeline (Delta Live Tables)** with
   expectations and `APPLY CHANGES` (AUTO CDC).

Both share one tested Python package for data-quality rules and business logic, and both deploy with a
**Databricks Asset Bundle** on serverless compute (works on Databricks Free Edition).

```mermaid
flowchart LR
  G[Generator<br/>1 batch = 1 day] -->|JSON / CSV files| L[(Landing volume)]
  L -->|Auto Loader| B[Bronze<br/>bronze_orders<br/>bronze_customers]
  B -->|clean + rules| Q[(Quarantine<br/>with broken rule names)]
  B -->|dedupe + MERGE| S1[silver_orders<br/>latest status]
  B -->|SCD Type 2 MERGE| S2[dim_customer<br/>full history]
  S1 --> G1[gold_daily_city_sales<br/>city at order time]
  S2 --> G1
  S1 --> G2[gold_customer_value]
  S2 --> G2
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
| Unexpected new columns | Auto Loader `rescue` mode puts them in `_rescued_data` instead of failing |

**Point-in-time join.** `gold_daily_city_sales` joins each order to the customer version that was valid
*when the order was placed* (`order_ts` between `start_ts` and `end_ts`), so June revenue stays in Pune
even after the customer moves to Mumbai.

**Reconciliation.** The gold notebook fails the job if gold revenue or order counts don't match silver, or a
customer has two current rows.

## Layout

```
src/lakehouse/
  quality.py      data-quality rules (SQL expressions) - shared by notebooks and the Lakeflow pipeline
  transforms.py   parse, validate/quarantine, dedupe, point-in-time join, gold tables (pure DataFrame code)
  merge.py        Delta MERGE: idempotent order upsert, SCD Type 2 in one MERGE
  generate.py     deterministic synthetic batches with planted problems
notebooks/        00 generate -> 01 bronze (Auto Loader) -> 02 silver (MERGE) -> 03 gold (+ checks)
pipelines/        orders_pipeline.py - the Lakeflow / DLT version (expectations, APPLY CHANGES SCD1/SCD2)
databricks.yml    Asset Bundle: the Job (4 tasks) and the pipeline, serverless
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
databricks bundle run -t free lakehouse_job --params batch=0
databricks bundle run -t free lakehouse_job --params batch=1     # a second day: moves, updates, late orders
databricks bundle run -t free lakehouse_job --params batch=2
databricks bundle run -t free orders_pipeline                    # the declarative version, into lakehouse_dlt
```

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

`tests/test_end_to_end.py` runs three days of generated data through bronze -> silver -> gold with the same
functions the notebooks call (`lakehouse.pipeline`), and checks the result against an independent
plain-Python model (`tests/reference.py`):

| Over 3 days | Rows |
|---|---|
| Raw orders landed | 507 |
| Quarantined (bad quantity, price, timestamp or status) | 12 |
| Orders in silver after dedup + MERGE of updates | 450 |
| Customers / SCD2 rows (8 moved city) | 44 / 52 |

It also checks gold reconciles with silver, stale customer updates never apply, and that replaying a day
leaves every table unchanged.

## Tech

PySpark · Delta Lake (MERGE, SCD Type 2) · Auto Loader · Structured Streaming (`availableNow`, `foreachBatch`) ·
Lakeflow Declarative Pipelines / Delta Live Tables (expectations, APPLY CHANGES) · Unity Catalog (volumes) ·
Databricks Asset Bundles · Databricks Jobs · serverless · pytest · GitHub Actions
