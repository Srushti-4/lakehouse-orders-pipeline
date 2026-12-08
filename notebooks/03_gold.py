# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: business tables
# MAGIC - `gold_daily_city_sales` - revenue per day and city, using the customer's city **at the time of the
# MAGIC   order** (point-in-time join on the SCD Type 2 dimension), so history doesn't change when someone moves.
# MAGIC - `gold_customer_value` - one row per customer: current city, first/last order, orders, revenue.
# MAGIC
# MAGIC Gold is small and fully derived, so it is rebuilt each run; the checks at the end fail the job if the
# MAGIC numbers don't reconcile with silver.

# COMMAND ----------

import os
import sys

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "lakehouse")
dbutils.widgets.text("src_path", "../src")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
sys.path.append(os.path.abspath(dbutils.widgets.get("src_path")))

from lakehouse.pipeline import build_gold, reconcile  # noqa: E402

db = f"{catalog}.{schema}"
build_gold(spark, db)
display(spark.table(f"{db}.gold_daily_city_sales"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reconciliation checks

# COMMAND ----------

checks = reconcile(spark, db)
for name, ok in checks.items():
    print(("PASS  " if ok else "FAIL  ") + name)
assert all(checks.values()), "Gold does not reconcile with silver - see the checks above"
