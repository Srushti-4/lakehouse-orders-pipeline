# Lakeflow Declarative Pipeline (Delta Live Tables) version of the same lakehouse.
#
# The notebooks build each layer by hand (Auto Loader, foreachBatch, MERGE). Here the same result is
# declared and Databricks manages checkpoints, retries, ordering and lineage:
#   - expectations drop bad rows and record how many broke each rule (pipeline event log / UI),
#   - AUTO CDC (apply_changes) does the deduplication, out-of-order handling and SCD Type 2 history.
# Data-quality rules and gold logic are imported from src/lakehouse, so both versions stay identical.
import sys

import dlt
from pyspark.sql import functions as F

sys.path.append(spark.conf.get("lakehouse.src_path"))
from lakehouse.quality import CUSTOMER_RULES, ORDER_RULES  # noqa: E402
from lakehouse import transforms as T  # noqa: E402

LANDING = spark.conf.get("lakehouse.landing")


def _auto_loader(source: str, fmt: str, **options):
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", fmt)
            .option("cloudFiles.inferColumnTypes", "false")
            .options(**options)
            .load(f"{LANDING}/{source}")
            .select("*", F.col("_metadata.file_path").alias("_source_file"),
                    F.current_timestamp().alias("_ingested_at")))


# ---------- bronze

@dlt.table(comment="Raw order events from the landing volume (Auto Loader).")
def bronze_orders():
    return _auto_loader("orders", "json")


@dlt.table(comment="Raw customer change records (CDC) from the landing volume.")
def bronze_customers():
    return _auto_loader("customers", "csv", header="true")


# ---------- silver

@dlt.view(comment="Typed orders that pass every data-quality rule.")
@dlt.expect_all_or_drop(ORDER_RULES)
def orders_clean():
    return T.parse_orders(spark.readStream.table("bronze_orders"))


@dlt.view(comment="Typed customer records that pass every data-quality rule.")
@dlt.expect_all_or_drop(CUSTOMER_RULES)
def customers_clean():
    return T.parse_customers(spark.readStream.table("bronze_customers"))


dlt.create_streaming_table("silver_orders", comment="One row per order, latest status (SCD Type 1).")
dlt.apply_changes(target="silver_orders", source="orders_clean", keys=["order_id"],
                  sequence_by=F.col("updated_at"), stored_as_scd_type=1)

dlt.create_streaming_table("dim_customer", comment="Customer history (SCD Type 2): __START_AT / __END_AT.")
dlt.apply_changes(target="dim_customer", source="customers_clean", keys=["customer_id"],
                  sequence_by=F.col("updated_at"), stored_as_scd_type=2,
                  except_column_list=["_source_file", "_ingested_at"])


# ---------- gold (materialized views)

@dlt.table(comment="Daily revenue per city, using each customer's city at order time.")
def gold_daily_city_sales():
    orders, dim = spark.read.table("silver_orders"), spark.read.table("dim_customer")
    return T.gold_daily_city_sales(T.orders_with_customer_version(orders, dim, start="__START_AT", end="__END_AT"))


@dlt.table(comment="One row per customer: current city, orders and revenue.")
def gold_customer_value():
    dim = spark.read.table("dim_customer").withColumn("is_current", F.col("__END_AT").isNull())
    return T.gold_customer_value(spark.read.table("silver_orders"), dim)
