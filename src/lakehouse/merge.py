"""Delta Lake MERGE writes for the silver layer: idempotent upserts and SCD Type 2 history.

Both functions can be re-run with the same input without changing the result, so a failed or repeated
batch is safe to replay. Both silver tables keep a change data feed, which the gold step reads to
recompute only what changed.
"""
from __future__ import annotations

from pyspark.sql import DataFrame

from .transforms import latest_per_key

CUSTOMER_TRACKED = ("name", "city", "segment")


def _exists(spark, table: str) -> bool:
    return spark.catalog.tableExists(table)


def merge_orders(updates: DataFrame, target: str) -> None:
    """Upsert orders on order_id. A re-sent order replaces the stored one only if it is newer
    (updated_at), so late or replayed files never roll a status back."""
    spark = updates.sparkSession
    updates = latest_per_key(updates, ["order_id"], "updated_at")
    if not _exists(spark, target):
        updates.limit(0).write.format("delta").saveAsTable(target)
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    updates.createOrReplaceTempView("_orders_updates")
    spark.sql(f"""
        MERGE INTO {target} t
        USING _orders_updates s
        ON t.order_id = s.order_id
        WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def merge_scd2(updates: DataFrame, target: str, key: str = "customer_id",
               tracked: tuple[str, ...] = CUSTOMER_TRACKED, ts: str = "updated_at") -> None:
    """SCD Type 2: when a tracked attribute changes, close the current row (end_ts, is_current = false)
    and insert a new current version. Unchanged records and records older than the current version
    are ignored. One MERGE does both steps by feeding each changed key in twice: once with its key
    (matches and closes the current row) and once with a NULL merge key (never matches, so it is inserted).
    """
    spark = updates.sparkSession
    updates = latest_per_key(updates.select(key, *tracked, ts), [key], ts)
    if not _exists(spark, target):
        cols = ", ".join(f"{c} STRING" for c in (key, *tracked))
        spark.sql(f"CREATE TABLE {target} ({cols}, start_ts TIMESTAMP, end_ts TIMESTAMP, is_current BOOLEAN) "
                  "USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    updates.createOrReplaceTempView("_scd2_updates")
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in tracked)
    newer = f"s.{ts} > t.start_ts"
    insert_cols = ", ".join((key, *tracked, "start_ts", "end_ts", "is_current"))
    insert_vals = ", ".join([f"s.{c}" for c in (key, *tracked)] + [f"s.{ts}", "NULL", "true"])
    spark.sql(f"""
        MERGE INTO {target} t
        USING (
            SELECT s.{key} AS _merge_key, s.* FROM _scd2_updates s
            UNION ALL
            SELECT NULL AS _merge_key, s.* FROM _scd2_updates s
            JOIN {target} t ON s.{key} = t.{key} AND t.is_current
            WHERE ({changed}) AND {newer}
        ) s
        ON t.{key} = s._merge_key AND t.is_current
        WHEN MATCHED AND ({changed}) AND {newer} THEN
            UPDATE SET is_current = false, end_ts = s.{ts}
        WHEN NOT MATCHED THEN
            INSERT ({insert_cols}) VALUES ({insert_vals})
    """)
