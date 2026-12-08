"""The pipeline steps the notebooks run, as plain functions - so the end-to-end test runs the same code.

Notebook 01 ingests with Auto Loader; `read_landing_batch` is the batch equivalent used by the test.
Notebooks 02 and 03 call `silver_orders_batch`, `silver_customers_batch`, `build_gold` and `reconcile`.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .merge import merge_orders, merge_scd2
from .transforms import (
    CANCELLED,
    gold_customer_value,
    gold_daily_city_sales,
    orders_with_customer_version,
    split_customers,
    split_orders,
)

ORDER_FIELDS = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "order_ts", "status", "updated_at"]
CUSTOMER_FIELDS = ["customer_id", "name", "city", "segment", "updated_at"]


def read_landing_batch(spark, landing: str, batch: int) -> tuple[DataFrame, DataFrame]:
    """Bronze rows for one batch's files, every column as a string (like Auto Loader without type inference)."""
    meta = [F.col("_metadata.file_path").alias("_source_file"), F.current_timestamp().alias("_ingested_at")]
    orders = (spark.read.schema(", ".join(f"{c} STRING" for c in ORDER_FIELDS))
              .json(f"{landing}/orders/batch_{batch:04d}.json").select("*", *meta))
    customers = (spark.read.option("header", True).schema(", ".join(f"{c} STRING" for c in CUSTOMER_FIELDS))
                 .csv(f"{landing}/customers/batch_{batch:04d}.csv").select("*", *meta))
    return orders, customers


def _quarantine(bad: DataFrame, table: str) -> None:
    (bad.withColumn("_quarantined_at", F.current_timestamp())
        .write.format("delta").mode("append").option("mergeSchema", True).saveAsTable(table))


def silver_orders_batch(bronze: DataFrame, db: str) -> None:
    """Validate, quarantine bad rows, deduplicate and MERGE one batch of bronze orders."""
    good, bad = split_orders(bronze)
    _quarantine(bad, f"{db}.silver_orders_quarantine")
    merge_orders(good, f"{db}.silver_orders")


def silver_customers_batch(bronze: DataFrame, db: str) -> None:
    """Validate, quarantine bad rows and apply one batch of customer changes as SCD Type 2."""
    good, bad = split_customers(bronze)
    _quarantine(bad, f"{db}.silver_customers_quarantine")
    merge_scd2(good, f"{db}.dim_customer")


def build_gold(spark, db: str) -> None:
    orders, dim = spark.table(f"{db}.silver_orders"), spark.table(f"{db}.dim_customer")
    for name, df in (("gold_daily_city_sales", gold_daily_city_sales(orders_with_customer_version(orders, dim))),
                     ("gold_customer_value", gold_customer_value(orders, dim))):
        df.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{db}.{name}")


def reconcile(spark, db: str) -> dict[str, bool]:
    """Checks that gold agrees with silver. All must be True."""
    orders, dim = spark.table(f"{db}.silver_orders"), spark.table(f"{db}.dim_customer")
    daily, value = spark.table(f"{db}.gold_daily_city_sales"), spark.table(f"{db}.gold_customer_value")
    revenue = orders.filter(~F.col("status").isin(*CANCELLED)).agg(F.sum("amount")).first()[0] or 0
    return {
        "daily revenue = silver revenue": (daily.agg(F.sum("revenue")).first()[0] or 0) == revenue,
        "customer revenue = silver revenue": (value.agg(F.sum("revenue")).first()[0] or 0) == revenue,
        "every order counted once in daily sales": (daily.agg(F.sum("orders")).first()[0] or 0) == orders.count(),
        "one current row per customer":
            dim.filter("is_current").groupBy("customer_id").count().filter("count > 1").count() == 0,
        "no duplicate orders in silver": orders.select("order_id").distinct().count() == orders.count(),
    }
