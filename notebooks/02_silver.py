# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: clean, validate, deduplicate, MERGE
# MAGIC Reads only the bronze rows added since the last run (a stream on the bronze table with a checkpoint),
# MAGIC and for each micro-batch:
# MAGIC - **orders** - typed, checked against the data-quality rules (bad rows go to `silver_orders_quarantine`
# MAGIC   with the rule names they broke), deduplicated, then **MERGE**d on `order_id`; a re-sent order only
# MAGIC   replaces the stored one if it is newer, so status never rolls back.
# MAGIC - **customers** - same checks, then an **SCD Type 2** MERGE into `dim_customer`: a city change closes the
# MAGIC   current row and adds a new version; stale and unchanged records are ignored.

# COMMAND ----------

import os
import sys

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "lakehouse")
dbutils.widgets.text("src_path", "../src")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
sys.path.append(os.path.abspath(dbutils.widgets.get("src_path")))

from lakehouse.merge import merge_orders, merge_scd2  # noqa: E402
from lakehouse.transforms import split_customers, split_orders  # noqa: E402

db = f"{catalog}.{schema}"
checkpoints = f"/Volumes/{catalog}/{schema}/checkpoints"

# COMMAND ----------


def quarantine(bad, table):
    (bad.withColumn("_quarantined_at", F.current_timestamp())
        .write.format("delta").mode("append").option("mergeSchema", True).saveAsTable(table))


def orders_batch(batch_df, batch_id):
    good, bad = split_orders(batch_df)
    quarantine(bad, f"{db}.silver_orders_quarantine")
    merge_orders(good, f"{db}.silver_orders")


def customers_batch(batch_df, batch_id):
    good, bad = split_customers(batch_df)
    quarantine(bad, f"{db}.silver_customers_quarantine")
    merge_scd2(good, f"{db}.dim_customer")


for source, handler in (("bronze_orders", orders_batch), ("bronze_customers", customers_batch)):
    (spark.readStream.table(f"{db}.{source}")
        .writeStream.foreachBatch(handler)
        .option("checkpointLocation", f"{checkpoints}/silver_from_{source}")
        .trigger(availableNow=True)
        .start()
        .awaitTermination())

# COMMAND ----------

for t in ("silver_orders", "silver_orders_quarantine", "dim_customer", "silver_customers_quarantine"):
    if spark.catalog.tableExists(f"{db}.{t}"):
        print(f"{t}: {spark.table(f'{db}.{t}').count()} rows")
display(spark.sql(f"""
    SELECT explode(_dq_failures) AS broken_rule, count(*) AS rows
    FROM {db}.silver_orders_quarantine GROUP BY 1 ORDER BY 2 DESC"""))
