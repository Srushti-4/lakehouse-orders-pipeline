# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Generate a batch of source data
# MAGIC Writes one day of order events (JSON lines) and customer changes (CSV) to the landing volume -
# MAGIC including duplicates, late orders, status updates, bad records and out-of-order customer updates.
# MAGIC From batch 2 orders carry a new `coupon_code` field (schema change); batch 3 adds a GDPR erasure request.
# MAGIC Run with `batch = 0, 1, 2, ...` to simulate days arriving.

# COMMAND ----------

import os
import sys

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "lakehouse")
dbutils.widgets.text("batch", "0")
dbutils.widgets.text("src_path", "../src")

catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
batch = int(dbutils.widgets.get("batch"))
sys.path.append(os.path.abspath(dbutils.widgets.get("src_path")))

from lakehouse.generate import make_deletions, write_batch  # noqa: E402

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}_dlt")      # for the Lakeflow pipeline
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.checkpoints")

landing = f"/Volumes/{catalog}/{schema}/landing"
n_orders, n_customers = write_batch(landing, batch)
print(f"Batch {batch}: {n_orders} order events, {n_customers} customer records, "
      f"{len(make_deletions(batch))} erasure requests -> {landing}")
