# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: business tables, run metrics and the quality gate
# MAGIC - `gold_daily_city_sales` - revenue per day and city, using the customer's city **at the time of the
# MAGIC   order** (point-in-time join on the SCD Type 2 dimension), so history doesn't change when someone moves.
# MAGIC - `gold_customer_value` - one row per customer: current city, first/last order, orders, revenue.
# MAGIC
# MAGIC **Incremental or full, per table**: the silver **change data feed** says which orders and customer versions
# MAGIC changed. If that touches at most `max_incremental_share` (5%) of a table's keys, only those dates / customers
# MAGIC are recomputed and MERGEd; otherwise the table is rebuilt - the benchmark showed a rebuild is faster for big
# MAGIC changes. The choice is logged in `pipeline_runs.gold_mode`.
# MAGIC
# MAGIC **Run metrics + quality gate**: every run appends a row to `pipeline_runs` (rows per layer, quarantine rate,
# MAGIC most-broken rule, unexpected source columns, how much gold was recomputed, reconciliation). The job fails if
# MAGIC more than `max_quarantine_rate` of the batch was quarantined or gold doesn't reconcile with silver.

# COMMAND ----------

import os
import sys

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "lakehouse")
dbutils.widgets.text("src_path", "../src")
dbutils.widgets.text("batch", "latest")   # "latest" when the run was started by new files
dbutils.widgets.text("max_quarantine_rate", "0.05")
dbutils.widgets.dropdown("full_refresh", "false", ["false", "true"])
dbutils.widgets.text("max_incremental_share", "0.05")   # above this share of keys changed, rebuild the table
dbutils.widgets.dropdown("optimize", "true", ["true", "false"])
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
sys.path.append(os.path.abspath(dbutils.widgets.get("src_path")))

from lakehouse.monitoring import latest_batch  # noqa: E402
from lakehouse.pipeline import build_gold, optimize_layout, reconcile, record_run  # noqa: E402

db = f"{catalog}.{schema}"
gold = build_gold(spark, db, full_refresh=dbutils.widgets.get("full_refresh") == "true",
                  max_incremental_share=float(dbutils.widgets.get("max_incremental_share")))
print("Gold:", gold)
display(spark.table(f"{db}.gold_daily_city_sales"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reconciliation, run metrics and the gate

# COMMAND ----------

for name, ok in reconcile(spark, db).items():
    print(("PASS  " if ok else "FAIL  ") + name)
batch = dbutils.widgets.get("batch")
batch = latest_batch(spark.table(f"{db}.bronze_orders")) if batch == "latest" else int(batch)
run = record_run(spark, db, batch, gold,
                 max_quarantine_rate=float(dbutils.widgets.get("max_quarantine_rate")))
display(spark.table(f"{db}.pipeline_runs").orderBy("run_at"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Layout: liquid clustering + OPTIMIZE
# MAGIC Clustering silver orders by `customer_id, order_ts` and gold by `order_date` / `customer_id` keeps the
# MAGIC erasure MERGEs (by customer) and incremental gold (by date) reading few files.

# COMMAND ----------

if dbutils.widgets.get("optimize") == "true":
    optimize_layout(spark, db)

assert run["gate_passed"], f"Quality gate failed: {run['gate_failures']}"
