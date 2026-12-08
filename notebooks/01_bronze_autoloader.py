# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: ingest raw files with Auto Loader
# MAGIC - **Incremental**: Auto Loader remembers which files it has read (checkpoint), so each run picks up only
# MAGIC   new files - re-running is safe.
# MAGIC - **Raw and replayable**: data is stored as received, plus `_source_file` and `_ingested_at`.
# MAGIC - **Schema change**: `addNewColumns` - when a file brings a new column (orders gain `coupon_code` on day 3)
# MAGIC   Auto Loader records it in the schema location and stops the stream once; the job's task retry restarts
# MAGIC   it with the new column (`max_retries` on the bronze task in `databricks.yml`). Values that don't fit the
# MAGIC   schema still go to `_rescued_data` instead of failing the load.
# MAGIC - `trigger(availableNow=True)` processes everything new and stops - batch cost, streaming bookkeeping.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "lakehouse")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")

landing = f"/Volumes/{catalog}/{schema}/landing"
checkpoints = f"/Volumes/{catalog}/{schema}/checkpoints"


def ingest(source: str, fmt: str, table: str, schema: str | None = None, **options):
    reader = spark.readStream.format("cloudFiles")
    if schema:
        reader = reader.schema(schema)
    stream = (reader
              .option("cloudFiles.format", fmt)
              .option("cloudFiles.schemaLocation", f"{checkpoints}/{table}_schema")
              .option("cloudFiles.schemaEvolutionMode", "addNewColumns" if schema is None else "none")
              .options(**options)
              .load(f"{landing}/{source}")
              .select("*", F.col("_metadata.file_path").alias("_source_file"),
                      F.current_timestamp().alias("_ingested_at")))
    query = (stream.writeStream
             .option("checkpointLocation", f"{checkpoints}/{table}")
             .trigger(availableNow=True)
             .toTable(f"{catalog}.{schema}.{table}"))
    query.awaitTermination()
    print(f"{table}: {spark.table(f'{catalog}.{schema}.{table}').count()} rows")


# All columns as strings: typing and validation happen in silver, so a bad value never blocks ingestion.
ingest("orders", "json", "bronze_orders", **{"cloudFiles.inferColumnTypes": "false"})
ingest("customers", "csv", "bronze_customers", header="true", **{"cloudFiles.inferColumnTypes": "false"})
# GDPR erasure requests: a fixed two-column schema.
ingest("deletions", "csv", "bronze_deletions", schema="customer_id STRING, requested_at STRING", header="true")
