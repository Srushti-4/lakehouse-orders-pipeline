"""Benchmark at realistic volume: one day's MERGE into a large silver table, and incremental gold vs a full rebuild.

    python scripts/benchmark.py                       # 60 days x 50,000 orders/day, 500,000 customers
    python scripts/benchmark.py --days 30 --orders-per-day 20000

Builds silver directly with Spark (millions of rows in seconds), then applies one new day the way the pipeline
does: new orders + status updates to yesterday's orders (merge_orders), customer moves (merge_scd2), then
build_gold. It checks that incremental gold equals a full rebuild, then times the full rebuild on the same data.
Runs in CI on a GitHub-hosted runner (4 vCPU): absolute times are noisy - the ratios are the point.
Writes results/benchmark.md (and the GitHub step summary when run in Actions).
"""
from __future__ import annotations

import argparse
import os
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

from delta import configure_spark_with_delta_pip  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse.merge import merge_orders, merge_scd2  # noqa: E402
from lakehouse.pipeline import GOLD_STATE, _save_state, build_gold, full_gold_frames  # noqa: E402
from lakehouse.transforms import compare_tables  # noqa: E402

DB = "bench"
CITIES = ["Bengaluru", "Mumbai", "Delhi", "Chennai", "Hyderabad", "Pune"]
START = 1748736000                                    # 2025-06-01 00:00:00 UTC


def session(warehouse: str) -> SparkSession:
    builder = (SparkSession.builder.master("local[*]").appName("lakehouse-benchmark")
               .config("spark.driver.memory", "8g")
               .config("spark.sql.shuffle.partitions", "16")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.warehouse.dir", warehouse)
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    return configure_spark_with_delta_pip(builder).getOrCreate()


def orders(spark, first_id: int, n: int, days: int, customers: int, status: str = "placed", updated_days: int = 0):
    """n orders with ids first_id.. spread over `days` days (day = id % days), in the silver schema."""
    day = (F.col("id") % days) if days else F.lit(0)
    placed = F.lit(START) + day * 86400 + 36000 + F.col("id") % 43200
    price = (F.col("id") % 12 + 1) * 37.5 + 99
    return spark.range(first_id, first_id + n).select(
        F.format_string("O%010d", "id").alias("order_id"),
        F.format_string("C%06d", (F.col("id") * 7919) % customers).alias("customer_id"),
        F.format_string("P%02d", F.col("id") % 12 + 1).alias("product_id"),
        (F.col("id") % 5 + 1).cast("int").alias("quantity"),
        price.cast("decimal(10,2)").alias("unit_price"),
        F.timestamp_seconds(placed).alias("order_ts"),
        F.lit(status).alias("status"),
        F.when(F.col("id") % 3 == 0, F.lit("SAVE10")).alias("coupon_code"),
        F.timestamp_seconds(placed + updated_days * 86400).alias("updated_at"),
    ).withColumn("amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)"))


def timed(fn):
    t = time.perf_counter()
    out = fn()
    return out, time.perf_counter() - t


def last_operation(spark, table: str) -> dict:
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["operationMetrics"]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--days", type=int, default=60)
    ap.add_argument("--orders-per-day", type=int, default=50_000)
    ap.add_argument("--customers", type=int, default=500_000)   # a day touches ~10% of them
    a = ap.parse_args()
    spark = session(tempfile.mkdtemp(prefix="bench-wh-"))
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    history_rows = a.days * a.orders_per_day

    # ---- history: silver orders written directly (with change data feed), one dim version per customer
    hist = orders(spark, 0, history_rows, a.days, a.customers)
    # One file per day, like a table that has been loaded day by day: file statistics then let Delta skip
    # files when only a few dates are read or merged.
    hist.repartitionByRange(a.days, "order_ts").write.format("delta").saveAsTable(f"{DB}.silver_orders")
    spark.sql(f"ALTER TABLE {DB}.silver_orders SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    dim = spark.range(a.customers).select(
        F.format_string("C%06d", "id").alias("customer_id"), F.format_string("Customer %06d", "id").alias("name"),
        F.element_at(F.array(*[F.lit(c) for c in CITIES]), (F.col("id") % len(CITIES) + 1).cast("int")).alias("city"),
        F.when(F.col("id") % 4 == 0, "business").otherwise("consumer").alias("segment"),
        F.timestamp_seconds(F.lit(START - 30 * 86400)).alias("updated_at"))
    merge_scd2(dim, f"{DB}.dim_customer")
    _, t_first = timed(lambda: build_gold(spark, DB))
    files_before = spark.sql(f"DESCRIBE DETAIL {DB}.silver_orders").first()["numFiles"]

    # ---- one new day: new orders, status updates for 2% of yesterday's orders, 200 customers move
    new = orders(spark, history_rows, a.orders_per_day, 0, a.customers).withColumn(
        "order_ts", F.col("order_ts") + F.expr(f"INTERVAL {a.days} DAYS")).withColumn(
        "updated_at", F.col("updated_at") + F.expr(f"INTERVAL {a.days} DAYS"))
    yesterday = list(range(a.days - 1, history_rows, a.days))[::50]              # 2% of the last day's orders
    upd_ids = spark.createDataFrame([(f"O{i:010d}",) for i in yesterday], "order_id string")
    updates = (orders(spark, 0, history_rows, a.days, a.customers, status="shipped", updated_days=1)
               .join(upd_ids, "order_id"))
    day = new.unionByName(updates)
    n_day = day.count()
    _, t_merge = timed(lambda: merge_orders(day, f"{DB}.silver_orders"))
    m = last_operation(spark, f"{DB}.silver_orders")

    move_ts = START + a.days * 86400 + 3 * 3600
    moves = (spark.table(f"{DB}.dim_customer").filter("is_current").orderBy("customer_id").limit(200)
             .select("customer_id", "name", F.lit("Kolkata").alias("city"), "segment",
                     F.timestamp_seconds(F.lit(move_ts)).alias("updated_at")))
    _, t_scd2 = timed(lambda: merge_scd2(moves, f"{DB}.dim_customer"))

    def matches_full() -> bool:
        return all(compare_tables(spark.table(f"{DB}.{name}"), full) == (0, 0)
                   for name, full in full_gold_frames(spark, DB).items())

    # The same day's change, three ways. Resetting the gold state between runs makes each one redo the work.
    state = {r["source_table"]: r["version"] for r in spark.table(f"{DB}.{GOLD_STATE}").collect()}
    gold, t_incr = timed(lambda: build_gold(spark, DB, max_incremental_share=1.0))      # forced incremental
    same = matches_full()
    _save_state(spark, DB, state)
    auto, t_auto = timed(lambda: build_gold(spark, DB))                                  # per-table choice
    same = same and matches_full()
    full, t_full = timed(lambda: build_gold(spark, DB, full_refresh=True))
    total_dates = spark.table(f"{DB}.gold_daily_city_sales").select("order_date").distinct().count()
    total_customers = spark.table(f"{DB}.gold_customer_value").count()

    md = [
        "# Benchmark",
        "",
        f"History: **{history_rows:,} orders** over {a.days} days, {a.customers:,} customers. "
        f"New day: **{n_day:,} order events** ({a.orders_per_day:,} new + {len(yesterday):,} status updates), "
        "200 customers move city.",
        "Local Spark + Delta on a GitHub Actions runner (4 vCPU) - absolute times are noisy; compare ratios.",
        "",
        "| Step | Time | Detail |",
        "|---|---|---|",
        f"| Day's MERGE into silver_orders | {t_merge:.1f} s | {int(m.get('numTargetRowsInserted', 0)):,} inserted, "
        f"{int(m.get('numTargetRowsUpdated', 0)):,} updated; files rewritten {m.get('numTargetFilesRemoved', '?')} "
        f"of {files_before} |",
        f"| SCD2 MERGE (200 moves) | {t_scd2:.1f} s | |",
        f"| Gold, forced incremental | {t_incr:.1f} s | daily {gold['daily_s']} s ({gold['dates']} of {total_dates} "
        f"dates), customer value {gold['customer_value_s']} s ({gold['customers']:,} of {total_customers:,}) |",
        f"| **Gold, automatic choice** | **{t_auto:.1f} s** | daily: {auto['daily']} ({auto['daily_s']} s), "
        f"customer value: {auto['customer_value']} ({auto['customer_value_s']} s) |",
        f"| Gold, full rebuild | {t_full:.1f} s | daily {full['daily_s']} s, "
        f"customer value {full['customer_value_s']} s |",
        f"| First gold build | {t_first:.1f} s | |",
        "",
        f"Incremental and automatic gold equal the full rebuild: **{'yes' if same else 'NO'}**. "
        f"Automatic vs full rebuild: **{t_full / t_auto:.2f}x**; forced incremental vs full: {t_full / t_incr:.2f}x.",
        "",
    ]
    out = "\n".join(md)
    print(out)
    (ROOT / "results").mkdir(exist_ok=True)
    (ROOT / "results" / "benchmark.md").write_text(out, encoding="utf-8")
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(out + "\n")
    spark.stop()
    return 0 if same else 1


if __name__ == "__main__":
    raise SystemExit(main())
