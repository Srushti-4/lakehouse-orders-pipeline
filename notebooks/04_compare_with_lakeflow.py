# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Do the two versions agree?
# MAGIC The same lakehouse is built twice: by the notebooks (schema `<schema>`) and by the Lakeflow / DLT pipeline
# MAGIC (schema `<schema>_dlt`). This compares their gold tables row by row and fails the job if they differ.

# COMMAND ----------

import os
import sys

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "lakehouse")
dbutils.widgets.text("src_path", "../src")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
sys.path.append(os.path.abspath(dbutils.widgets.get("src_path")))

from lakehouse.transforms import compare_tables  # noqa: E402

results = {}
for table in ("gold_daily_city_sales", "gold_customer_value"):
    a = spark.table(f"{catalog}.{schema}.{table}")
    b = spark.table(f"{catalog}.{schema}_dlt.{table}")
    results[table] = compare_tables(a, b)
    only_a, only_b = results[table]
    print(f"{'PASS' if (only_a, only_b) == (0, 0) else 'FAIL'}  {table}: "
          f"{only_a} rows only in notebooks, {only_b} only in Lakeflow")
assert all(r == (0, 0) for r in results.values()), "The notebook and Lakeflow gold tables differ"
