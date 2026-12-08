# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: clean, validate, deduplicate, MERGE - and erase on request
# MAGIC Reads only the bronze rows added since the last run (streams on the bronze tables with checkpoints):
# MAGIC - **erasure requests** - recorded in `gdpr_deleted_customers`, which keeps only a SHA-256 hash of the id.
# MAGIC - **orders** - typed, checked against the data-quality rules (bad rows go to `silver_orders_quarantine`
# MAGIC   with the rule names they broke), deduplicated, then **MERGE**d on `order_id`; a re-sent order only
# MAGIC   replaces the stored one if it is newer, so status never rolls back.
# MAGIC - **customers** - same checks, then an **SCD Type 2** MERGE into `dim_customer`: a city change closes the
# MAGIC   current row and adds a new version; stale and unchanged records are ignored.
# MAGIC - Rows of erased customers are dropped on the way in, then **every** registered customer is deleted from
# MAGIC   bronze, silver and quarantine - each run, so late or replayed data can't bring them back.
# MAGIC
# MAGIC Because bronze rows can now be deleted, the bronze streams use `skipChangeCommits` (a stream on a Delta
# MAGIC table otherwise stops when rows are deleted or updated upstream).

# COMMAND ----------

import os
import sys

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "lakehouse")
dbutils.widgets.text("src_path", "../src")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
sys.path.append(os.path.abspath(dbutils.widgets.get("src_path")))

from lakehouse.pipeline import (  # noqa: E402
    enforce_deletions,
    purge_erased_files,
    register_deletions,
    silver_customers_batch,
    silver_orders_batch,
)

db = f"{catalog}.{schema}"
checkpoints = f"/Volumes/{catalog}/{schema}/checkpoints"

# COMMAND ----------

handlers = {
    "bronze_deletions": lambda df, _id: register_deletions(df, db),     # first, so this batch is filtered too
    "bronze_orders": lambda df, _id: silver_orders_batch(df, db),
    "bronze_customers": lambda df, _id: silver_customers_batch(df, db),
}
for source, handler in handlers.items():
    (spark.readStream.option("skipChangeCommits", "true").table(f"{db}.{source}")
        .writeStream.foreachBatch(handler)
        .option("checkpointLocation", f"{checkpoints}/silver_from_{source}")
        .trigger(availableNow=True)
        .start()
        .awaitTermination())

removed = enforce_deletions(spark, db)
print("Erasure: rows removed per table:", removed or "none")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Making erasure physical
# MAGIC A DELETE removes rows from the current table, but older versions stay readable with time travel, and with
# MAGIC deletion vectors the rows are only marked as deleted inside the files. `purge_erased_files` runs
# MAGIC `REORG TABLE ... APPLY (PURGE)` and then `VACUUM` (7-day retention), so the data is physically gone after the
# MAGIC retention period. The end-to-end test proves it with a 0-hour retention.

# COMMAND ----------

if removed:
    purge_erased_files(spark, db)

# COMMAND ----------

for t in ("silver_orders", "silver_orders_quarantine", "dim_customer", "silver_customers_quarantine",
          "gdpr_deleted_customers"):
    if spark.catalog.tableExists(f"{db}.{t}"):
        print(f"{t}: {spark.table(f'{db}.{t}').count()} rows")
display(spark.sql(f"""
    SELECT explode(_dq_failures) AS broken_rule, count(*) AS rows
    FROM {db}.silver_orders_quarantine GROUP BY 1 ORDER BY 2 DESC"""))
