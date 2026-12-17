"""The pipeline steps the notebooks run, as plain functions - so the end-to-end test runs the same code.

Per batch (one day of files):
  bronze   append_bronze               (notebook 01 uses Auto Loader; this is the batch equivalent)
  silver   register_deletions -> silver_orders_batch -> silver_customers_batch -> enforce_deletions
  gold     build_gold (incremental, from the silver change data feed) -> record_run (metrics + quality gate)

Every step is idempotent: replaying a batch leaves every table as it was.
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .merge import merge_orders, merge_scd2
from .quality import MAX_QUARANTINE_RATE, ORDER_COLUMNS
from .transforms import (
    CANCELLED,
    gold_customer_value,
    gold_daily_city_sales,
    orders_with_customer_version,
    split_customers,
    split_orders,
)

META = ("_source_file", "_ingested_at", "_rescued_data")
DELETION_SCHEMA = "customer_id STRING, requested_at STRING"
REGISTRY = "gdpr_deleted_customers"
# Every table that holds customer data. Erasure removes the customer from all of them.
PII_TABLES = ("bronze_orders", "bronze_customers", "bronze_deletions", "silver_orders", "silver_orders_quarantine",
              "dim_customer", "silver_customers_quarantine")
GOLD_STATE = "_gold_state"
RUNS = "pipeline_runs"
# Liquid clustering keys (Databricks only - see optimize_layout).
CLUSTERING = {"silver_orders": ("customer_id", "order_ts"), "dim_customer": ("customer_id",),
              "gold_daily_city_sales": ("order_date",), "gold_customer_value": ("customer_id",)}


def _exists(spark, table: str) -> bool:
    return spark.catalog.tableExists(table)


def _sql_list(values) -> str:
    return ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)


def _files(df: DataFrame) -> list[str]:
    return [r[0] for r in df.select("_source_file").distinct().collect()] if "_source_file" in df.columns else []


# ---------------------------------------------------------------- bronze

def read_landing_batch(spark, landing: str, batch: int) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Bronze rows for one batch's files - orders, customers, deletion requests - every value as text.
    Order columns are inferred from the files, so a new source field (coupon_code) shows up as a new column,
    like Auto Loader with schemaEvolutionMode = addNewColumns."""
    meta = [F.col("_metadata.file_path").alias("_source_file"), F.current_timestamp().alias("_ingested_at")]
    name = f"batch_{batch:04d}"
    orders = spark.read.option("primitivesAsString", True).json(f"{landing}/orders/{name}.json").select("*", *meta)
    customers = spark.read.option("header", True).csv(f"{landing}/customers/{name}.csv").select("*", *meta)
    deletions = (spark.read.option("header", True).schema(DELETION_SCHEMA)
                 .csv(f"{landing}/deletions/{name}.csv").select("*", *meta))
    return orders, customers, deletions


def append_bronze(df: DataFrame, table: str) -> None:
    """Append raw rows, adding any new columns. Re-loading a file replaces its earlier rows (idempotent)."""
    spark = df.sparkSession
    files = _files(df)
    if files and _exists(spark, table):
        spark.sql(f"DELETE FROM {table} WHERE _source_file IN ({_sql_list(files)})")
    df.write.format("delta").mode("append").option("mergeSchema", True).saveAsTable(table)


# ---------------------------------------------------------------- deletions (GDPR erasure)

def register_deletions(bronze: DataFrame, db: str) -> None:
    """Record erasure requests in a registry that keeps only a SHA-256 hash of the customer id, never the id."""
    spark = bronze.sparkSession
    registry = f"{db}.{REGISTRY}"
    if not _exists(spark, registry):
        spark.sql(f"CREATE TABLE {registry} (customer_id_hash STRING, requested_at TIMESTAMP, "
                  "registered_at TIMESTAMP) USING DELTA")
    (bronze.select(F.sha2(F.trim(F.col("customer_id")), 256).alias("customer_id_hash"),
                   F.expr("try_to_timestamp(requested_at)").alias("requested_at"))
        .filter("customer_id_hash IS NOT NULL").dropDuplicates(["customer_id_hash"])
        .createOrReplaceTempView("_deletion_requests"))
    spark.sql(f"""
        MERGE INTO {registry} t USING _deletion_requests s ON t.customer_id_hash = s.customer_id_hash
        WHEN NOT MATCHED THEN INSERT (customer_id_hash, requested_at, registered_at)
                              VALUES (s.customer_id_hash, s.requested_at, current_timestamp())
    """)


def _drop_deleted(df: DataFrame, db: str) -> DataFrame:
    """Rows of erased customers never reach silver, even if their data arrives late or is replayed."""
    spark = df.sparkSession
    if not _exists(spark, f"{db}.{REGISTRY}"):
        return df
    gone = spark.table(f"{db}.{REGISTRY}").select("customer_id_hash")
    return df.join(gone, F.sha2(df["customer_id"], 256) == gone["customer_id_hash"], "left_anti")


def enforce_deletions(spark, db: str) -> dict[str, int]:
    """Delete every registered customer from bronze, silver and quarantine. Returns rows removed per table.
    Runs every batch, so data re-ingested later (a late file, a replay) is removed again. Old file versions
    stay readable through time travel until VACUUM removes them - see notebook 02."""
    registry = f"{db}.{REGISTRY}"
    if not _exists(spark, registry):
        return {}
    removed = {}
    for t in PII_TABLES:
        name = f"{db}.{t}"
        if not _exists(spark, name) or "customer_id" not in spark.table(name).columns:
            continue
        on = "sha2(trim(CAST(t.customer_id AS STRING)), 256) = r.customer_id_hash"
        n = spark.sql(f"SELECT count(*) FROM {name} t JOIN {registry} r ON {on}").first()[0]
        if n:
            spark.sql(f"MERGE INTO {name} t USING {registry} r ON {on} WHEN MATCHED THEN DELETE")
            removed[t] = n
    return removed


def purge_erased_files(spark, db: str, retain_hours: int = 168) -> None:
    """Make erasures physical. With deletion vectors (the Databricks default) DELETE only marks rows as removed,
    so on those tables REORG ... APPLY (PURGE) rewrites the files first; VACUUM then removes old files once
    they are older than the retention period (7 days by default), after which time travel cannot read the rows."""
    for t in PII_TABLES:
        name = f"{db}.{t}"
        if not _exists(spark, name):
            continue
        props = spark.sql(f"DESCRIBE DETAIL {name}").first()["properties"] or {}
        if str(props.get("delta.enableDeletionVectors", "false")).lower() == "true":
            spark.sql(f"REORG TABLE {name} APPLY (PURGE)")         # only needed with deletion vectors
        spark.sql(f"VACUUM {name} RETAIN {int(retain_hours)} HOURS")


# ---------------------------------------------------------------- silver

def _quarantine(bad: DataFrame, table: str, files: list[str]) -> None:
    """Append rejected rows. Reprocessing a file replaces that file's rows, so retries don't duplicate them."""
    spark = bad.sparkSession
    if files and _exists(spark, table):
        spark.sql(f"DELETE FROM {table} WHERE _source_file IN ({_sql_list(files)})")
    (bad.withColumn("_quarantined_at", F.current_timestamp())
        .write.format("delta").mode("append").option("mergeSchema", True).saveAsTable(table))


def silver_orders_batch(bronze: DataFrame, db: str) -> None:
    """Validate, quarantine bad rows, drop erased customers, deduplicate and MERGE one batch of orders."""
    good, bad = split_orders(bronze)
    _quarantine(_drop_deleted(bad, db), f"{db}.silver_orders_quarantine", _files(bronze))
    merge_orders(_drop_deleted(good, db), f"{db}.silver_orders")


def silver_customers_batch(bronze: DataFrame, db: str) -> None:
    """Validate, quarantine bad rows, drop erased customers and apply one batch of changes as SCD Type 2."""
    good, bad = split_customers(bronze)
    _quarantine(_drop_deleted(bad, db), f"{db}.silver_customers_quarantine", _files(bronze))
    merge_scd2(_drop_deleted(good, db), f"{db}.dim_customer")


# ---------------------------------------------------------------- gold

def _version(spark, table: str) -> int:
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]


def _changes(spark, table: str, start: int, end: int) -> DataFrame:
    return (spark.read.format("delta").option("readChangeFeed", "true")
            .option("startingVersion", start).option("endingVersion", end).table(table))


def _save_state(spark, db: str, versions: dict[str, int]) -> None:
    (spark.createDataFrame(list(versions.items()), "source_table STRING, version BIGINT")
        .write.format("delta").mode("overwrite").saveAsTable(f"{db}.{GOLD_STATE}"))


def full_gold_frames(spark, db: str) -> dict[str, DataFrame]:
    """Gold computed from scratch from silver (no writes)."""
    orders, dim = spark.table(f"{db}.silver_orders"), spark.table(f"{db}.dim_customer")
    return {"gold_daily_city_sales": gold_daily_city_sales(orders_with_customer_version(orders, dim)),
            "gold_customer_value": gold_customer_value(orders, dim)}


def _affected(spark, db: str, since: dict[str, int], now: dict[str, int]) -> tuple[set, DataFrame | None]:
    """(order dates, DataFrame of customer ids) whose gold rows may have changed since the last gold run.

    - a changed or deleted order: its date and its customer;
    - a new customer version from time S (a move, a new customer): that customer, and the dates of their
      orders placed at or after S - only those can switch city in the point-in-time join;
    - an erased customer: their deleted orders' dates come from the orders feed above.
    Customers stay a DataFrame (a day can touch tens of thousands); dates are few, so they are collected.
    """
    dates, customer_frames = set(), []
    orders = spark.table(f"{db}.silver_orders")
    if now["silver_orders"] > since["silver_orders"]:
        ch = _changes(spark, f"{db}.silver_orders", since["silver_orders"] + 1, now["silver_orders"])
        dates |= {r[0] for r in ch.select(F.to_date("order_ts")).distinct().collect()}
        customer_frames.append(ch.select("customer_id"))
    if now["dim_customer"] > since["dim_customer"]:
        ch = _changes(spark, f"{db}.dim_customer", since["dim_customer"] + 1, now["dim_customer"])
        customer_frames.append(ch.select("customer_id"))
        starts = (ch.filter("_change_type IN ('insert', 'update_postimage')")
                  .select("customer_id", F.when(F.col("_change_type") == "insert", F.col("start_ts"))
                          .otherwise(F.col("end_ts")).alias("since"))
                  .groupBy("customer_id").agg(F.min("since").alias("since")))
        moved = orders.join(F.broadcast(starts), "customer_id").filter(F.col("order_ts") >= F.col("since"))
        dates |= {r[0] for r in moved.select(F.to_date("order_ts")).distinct().collect()}
    dates.discard(None)
    if not customer_frames:
        return dates, None
    customers = customer_frames[0]
    for f in customer_frames[1:]:
        customers = customers.unionByName(f)
    return dates, customers.filter("customer_id IS NOT NULL").distinct()


def _on_dates(column: str, dates) -> str:
    """SQL condition: `column` (a timestamp) falls on one of `dates`. Written as ranges so Delta can skip files
    by their min/max statistics - to_date(column) IN (...) can't."""
    return " OR ".join(f"({column} >= TIMESTAMP'{d} 00:00:00' AND "
                       f"{column} < TIMESTAMP'{d + timedelta(days=1)} 00:00:00')" for d in sorted(dates))


def _merge_gold(spark, target: str, src: DataFrame, keys: tuple[str, ...], scope: str) -> None:
    """Replace the gold rows in scope (a SQL condition on t) with freshly computed ones, in one atomic MERGE."""
    src.createOrReplaceTempView("_gold_src")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    spark.sql(f"""
        MERGE INTO {target} t USING _gold_src s ON {on}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE AND {scope} THEN DELETE
    """)


def _merge_by_keys(spark, target: str, fresh: DataFrame, affected: DataFrame, key: str) -> None:
    """Replace the target rows for the affected keys with `fresh`, joining on a key table instead of listing keys
    in SQL. Affected keys with no fresh row (an erased customer) become delete markers."""
    cols = fresh.columns
    gone = (spark.table(target).select(key).join(affected, key)
            .join(fresh.select(key), key, "left_anti"))
    src = (fresh.withColumn("_delete", F.lit(False))
           .unionByName(gone.withColumn("_delete", F.lit(True)), allowMissingColumns=True))
    src.createOrReplaceTempView("_gold_src")
    spark.sql(f"""
        MERGE INTO {target} t USING _gold_src s ON t.{key} = s.{key}
        WHEN MATCHED AND s._delete THEN DELETE
        WHEN MATCHED THEN UPDATE SET {", ".join(f"{c} = s.{c}" for c in cols)}
        WHEN NOT MATCHED AND NOT s._delete THEN INSERT ({", ".join(cols)}) VALUES ({", ".join(f"s.{c}" for c in cols)})
    """)


MAX_INCREMENTAL_SHARE = 0.05


def choose_strategy(changed: int, total: int, max_share: float = MAX_INCREMENTAL_SHARE) -> str:
    """'incremental' when the change touches at most max_share of a gold table's keys, else 'full'.
    Measured at 3M orders: a day touching 10% of customers was faster to rebuild than to merge (benchmark)."""
    if changed == 0:
        return "none"
    # New keys (a first order on a new date, a new customer) are not in gold yet, so changed can exceed total.
    return "incremental" if changed / max(total, changed) <= max_share else "full"


def _write_full(spark, db: str, name: str, df: DataFrame) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{db}.{name}")


def build_gold(spark, db: str, full_refresh: bool = False,
               max_incremental_share: float = MAX_INCREMENTAL_SHARE) -> dict:
    """Update the gold tables from the silver change data feed. Each table chooses for itself: if the change
    touches at most `max_incremental_share` of its keys (dates / customers), only those are recomputed and
    MERGEd; otherwise the table is rebuilt, which is cheaper for big changes. The first run always builds in full.
    Returns {"mode", "daily", "customer_value", "dates", "customers", "daily_s", "customer_value_s"}."""
    now = {t: _version(spark, f"{db}.{t}") for t in ("silver_orders", "dim_customer")}
    gold_ready = all(_exists(spark, f"{db}.{t}") for t in ("gold_daily_city_sales", "gold_customer_value", GOLD_STATE))
    if full_refresh or not gold_ready:
        t0 = time.perf_counter()
        frames = full_gold_frames(spark, db)
        _write_full(spark, db, "gold_daily_city_sales", frames["gold_daily_city_sales"])
        t1 = time.perf_counter()
        _write_full(spark, db, "gold_customer_value", frames["gold_customer_value"])
        _save_state(spark, db, now)
        return {"mode": "full", "daily": "full", "customer_value": "full", "dates": None, "customers": None,
                "daily_s": round(t1 - t0, 2), "customer_value_s": round(time.perf_counter() - t1, 2)}

    since = {r["source_table"]: r["version"] for r in spark.table(f"{db}.{GOLD_STATE}").collect()}
    dates, customers = _affected(spark, db, since, now)
    orders, dim = spark.table(f"{db}.silver_orders"), spark.table(f"{db}.dim_customer")
    n_customers = customers.count() if customers is not None else 0   # no .cache(): not on serverless compute
    total_dates = spark.table(f"{db}.gold_daily_city_sales").select("order_date").distinct().count()
    total_customers = spark.table(f"{db}.gold_customer_value").count()
    daily = choose_strategy(len(dates), total_dates, max_incremental_share)
    value = choose_strategy(n_customers, total_customers, max_incremental_share)

    t0 = time.perf_counter()
    if daily == "incremental":
        _merge_gold(spark, f"{db}.gold_daily_city_sales",
                    gold_daily_city_sales(orders_with_customer_version(
                        orders.filter(_on_dates("order_ts", dates)), dim)),
                    ("order_date", "city"), "t.order_date IN (" + ", ".join(f"DATE'{d}'" for d in sorted(dates)) + ")")
    elif daily == "full":
        _write_full(spark, db, "gold_daily_city_sales", full_gold_frames(spark, db)["gold_daily_city_sales"])
    t1 = time.perf_counter()
    if value == "incremental":
        mine = F.broadcast(customers) if n_customers <= 200_000 else customers
        _merge_by_keys(spark, f"{db}.gold_customer_value",
                       gold_customer_value(orders.join(mine, "customer_id"), dim.join(mine, "customer_id")),
                       customers, "customer_id")
    elif value == "full":
        _write_full(spark, db, "gold_customer_value", full_gold_frames(spark, db)["gold_customer_value"])
    t2 = time.perf_counter()
    _save_state(spark, db, now)
    modes = {daily, value} - {"none"}
    return {"mode": modes.pop() if len(modes) == 1 else ("mixed" if modes else "incremental"),
            "daily": daily, "customer_value": value, "dates": len(dates), "customers": n_customers,
            "daily_s": round(t1 - t0, 2), "customer_value_s": round(t2 - t1, 2)}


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


# ---------------------------------------------------------------- run metrics and quality gate

def unexpected_columns(columns, expected=ORDER_COLUMNS) -> list[str]:
    """Source columns that are not in the contract (and not ingestion metadata)."""
    return sorted(c for c in columns if c not in expected and c not in META)


def gate_failures(metrics: dict, max_quarantine_rate: float = MAX_QUARANTINE_RATE) -> list[str]:
    """Reasons this run must fail. Empty list = the gate passes."""
    reasons = []
    if metrics["quarantine_rate"] > max_quarantine_rate:
        reasons.append(f"quarantine rate {metrics['quarantine_rate']:.1%} > {max_quarantine_rate:.1%}")
    if not metrics["reconciled"]:
        reasons.append("gold does not reconcile with silver")
    return reasons


RUN_SCHEMA = ("batch INT, run_at TIMESTAMP, bronze_orders BIGINT, quarantined_orders BIGINT, quarantine_rate DOUBLE, "
              "top_failed_rule STRING, bronze_customers BIGINT, quarantined_customers BIGINT, silver_orders BIGINT, "
              "dim_customer_rows BIGINT, current_customers BIGINT, erased_customers BIGINT, gold_mode STRING, "
              "gold_dates_recomputed INT, gold_customers_recomputed INT, unexpected_columns STRING, "
              "reconciled BOOLEAN, gate_passed BOOLEAN, gate_failures STRING")


def record_run(spark, db: str, batch: int, gold: dict, max_quarantine_rate: float = MAX_QUARANTINE_RATE) -> dict:
    """Measure this batch, decide the quality gate and append one row to pipeline_runs. Returns the row.
    The caller fails the job when gate_passed is False (after the row is written, so failures are logged)."""
    tag = f"batch_{batch:04d}."

    def rows(table: str):
        name = f"{db}.{table}"
        return spark.table(name).filter(F.col("_source_file").contains(tag)) if _exists(spark, name) else None

    def count(table: str) -> int:
        df = rows(table)
        return df.count() if df is not None else 0

    bronze_orders, quarantined = count("bronze_orders"), count("silver_orders_quarantine")
    q = rows("silver_orders_quarantine")
    top = (q.select(F.explode("_dq_failures").alias("r")).groupBy("r").count()
           .orderBy(F.desc("count"), "r").first()) if q is not None else None
    dim = spark.table(f"{db}.dim_customer")
    m = {
        "batch": batch, "run_at": datetime.now(),
        "bronze_orders": bronze_orders, "quarantined_orders": quarantined,
        "quarantine_rate": round(quarantined / bronze_orders, 4) if bronze_orders else 0.0,
        "top_failed_rule": top["r"] if top else None,
        "bronze_customers": count("bronze_customers"), "quarantined_customers": count("silver_customers_quarantine"),
        "silver_orders": spark.table(f"{db}.silver_orders").count(),
        "dim_customer_rows": dim.count(), "current_customers": dim.filter("is_current").count(),
        "erased_customers": spark.table(f"{db}.{REGISTRY}").count() if _exists(spark, f"{db}.{REGISTRY}") else 0,
        "gold_mode": gold["mode"] if gold["mode"] != "mixed"
        else f"daily={gold['daily']}, customer_value={gold['customer_value']}",
        "gold_dates_recomputed": gold["dates"],
        "gold_customers_recomputed": gold["customers"],
        "unexpected_columns": ", ".join(unexpected_columns(spark.table(f"{db}.bronze_orders").columns)) or None,
        "reconciled": all(reconcile(spark, db).values()),
    }
    failures = gate_failures(m, max_quarantine_rate)
    m["gate_passed"], m["gate_failures"] = not failures, "; ".join(failures) or None
    cols = [c.split()[0] for c in RUN_SCHEMA.split(", ")]
    (spark.createDataFrame([tuple(m[c] for c in cols)], RUN_SCHEMA)
        .write.format("delta").mode("append").saveAsTable(f"{db}.{RUNS}"))
    return m


# ---------------------------------------------------------------- layout (Databricks only)

def optimize_layout(spark, db: str) -> None:
    """Liquid clustering + OPTIMIZE, so MERGEs, erasures (by customer) and incremental gold (by date) read
    fewer files. Databricks only - not run in the local tests."""
    for table, cols in CLUSTERING.items():
        name = f"{db}.{table}"
        if not _exists(spark, name):
            continue
        current = spark.sql(f"DESCRIBE DETAIL {name}").first().asDict().get("clusteringColumns") or []
        if list(current) != list(cols):
            spark.sql(f"ALTER TABLE {name} CLUSTER BY ({', '.join(cols)})")
        spark.sql(f"OPTIMIZE {name}")
