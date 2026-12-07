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

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "lakehouse")
dbutils.widgets.text("src_path", "../src")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
sys.path.append(os.path.abspath(dbutils.widgets.get("src_path")))

from lakehouse.transforms import (  # noqa: E402
    CANCELLED, gold_customer_value, gold_daily_city_sales, orders_with_customer_version,
)

db = f"{catalog}.{schema}"
orders, dim = spark.table(f"{db}.silver_orders"), spark.table(f"{db}.dim_customer")

# COMMAND ----------

daily = gold_daily_city_sales(orders_with_customer_version(orders, dim))
value = gold_customer_value(orders, dim)
daily.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{db}.gold_daily_city_sales")
value.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{db}.gold_customer_value")
display(spark.table(f"{db}.gold_daily_city_sales"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reconciliation checks

# COMMAND ----------

silver_revenue = orders.filter(~F.col("status").isin(*CANCELLED)).agg(F.sum("amount")).first()[0] or 0
daily_revenue = spark.table(f"{db}.gold_daily_city_sales").agg(F.sum("revenue")).first()[0] or 0
value_revenue = spark.table(f"{db}.gold_customer_value").agg(F.sum("revenue")).first()[0] or 0
silver_orders = orders.count()
daily_orders = spark.table(f"{db}.gold_daily_city_sales").agg(F.sum("orders")).first()[0] or 0
current_dupes = dim.filter("is_current").groupBy("customer_id").count().filter("count > 1").count()

checks = {
    "daily revenue = silver revenue": daily_revenue == silver_revenue,
    "customer revenue = silver revenue": value_revenue == silver_revenue,
    "every order counted once in daily sales": daily_orders == silver_orders,
    "one current row per customer": current_dupes == 0,
}
for name, ok in checks.items():
    print(("PASS  " if ok else "FAIL  ") + name)
assert all(checks.values()), "Gold does not reconcile with silver - see the checks above"
