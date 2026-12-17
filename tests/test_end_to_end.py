"""End to end on local Spark + Delta: five days of generated data through bronze -> silver -> gold.

Runs the same functions the notebooks call (lakehouse.pipeline) and checks the result against an
independent plain-Python model (tests/reference.py). Day 3 adds a new source column (coupon_code), day 4
brings a GDPR erasure request. Then it replays a day and checks nothing changes, and finally shows that
VACUUM is what makes an erasure final. Runs in CI (needs delta-spark and a writable filesystem).
"""
import re
from decimal import Decimal

import pytest
from reference import expected

from lakehouse.generate import DELETION_BATCH, SCHEMA_CHANGE_BATCH, write_batch
from lakehouse.pipeline import (
    PII_TABLES,
    REGISTRY,
    append_bronze,
    build_gold,
    enforce_deletions,
    full_gold_frames,
    purge_erased_files,
    read_landing_batch,
    reconcile,
    record_run,
    register_deletions,
    silver_customers_batch,
    silver_orders_batch,
)
from lakehouse.transforms import compare_tables

DAYS = 5
DB = "e2e"
SNAPSHOT = ("bronze_orders", "bronze_customers", "bronze_deletions", "silver_orders", "silver_orders_quarantine",
            "dim_customer", "silver_customers_quarantine", REGISTRY, "gold_daily_city_sales", "gold_customer_value")


def run_day(spark, landing, day):
    """One day, in the order the job runs it (notebooks 01 -> 02 -> 03)."""
    orders, customers, deletions = read_landing_batch(spark, landing, day)
    for df, table in ((orders, "bronze_orders"), (customers, "bronze_customers"), (deletions, "bronze_deletions")):
        append_bronze(df, f"{DB}.{table}")
    register_deletions(deletions, DB)
    silver_orders_batch(orders, DB)
    silver_customers_batch(customers, DB)
    enforce_deletions(spark, DB)
    # Force the incremental path (the tiny test data would otherwise trip the 5% rebuild threshold), so the
    # test proves incremental gold is correct; choose_strategy itself is unit-tested.
    return record_run(spark, DB, day, build_gold(spark, DB, max_incremental_share=1.0))


def _snapshot(spark):
    drop = ("_ingested_at", "_quarantined_at")
    return {t: sorted(map(str, spark.table(f"{DB}.{t}").drop(*drop).collect())) for t in SNAPSHOT}


@pytest.fixture(scope="module")
def run(tmp_path_factory, request):
    spark = request.getfixturevalue("delta")
    landing = str(tmp_path_factory.mktemp("landing"))
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    metrics = []
    for day in range(DAYS):
        write_batch(landing, day)
        metrics.append(run_day(spark, landing, day))
    return spark, landing, metrics


def test_layers_match_the_reference_model(run):
    spark, _, _ = run
    exp = expected(DAYS)
    assert spark.table(f"{DB}.bronze_orders").count() == exp["bronze_orders"]
    assert spark.table(f"{DB}.bronze_customers").count() == exp["bronze_customers"]
    orders = spark.table(f"{DB}.silver_orders")
    assert orders.count() == exp["silver_orders"]
    assert {r["order_id"]: r["status"] for r in orders.select("order_id", "status").collect()} == exp["status"]
    assert spark.table(f"{DB}.silver_orders_quarantine").count() == exp["quarantined_orders"]
    revenue = spark.table(f"{DB}.gold_daily_city_sales").groupBy().sum("revenue").first()[0]
    assert revenue == Decimal(str(exp["revenue"])).quantize(Decimal("0.01"))


def test_scd2_history_matches_the_reference_model(run):
    spark, _, _ = run
    exp = expected(DAYS)
    dim = spark.table(f"{DB}.dim_customer")
    assert dim.count() == exp["dim_rows"] and dim.filter("is_current").count() == exp["customers"]
    assert exp["moved_customers"] >= 4                                        # the data really has moves
    history = {}
    for r in dim.orderBy("start_ts").collect():
        history.setdefault(r["customer_id"], []).append(r["city"])
    assert history == exp["history"]
    assert dim.filter("city = 'Kolkata'").count() == 0                        # stale updates never applied


def test_gold_reconciles_with_silver(run):
    spark, _, _ = run
    checks = reconcile(spark, DB)
    assert all(checks.values()), checks


def test_new_source_column_flows_to_silver(run):
    spark, _, _ = run
    assert "coupon_code" in spark.table(f"{DB}.bronze_orders").columns         # bronze schema evolved
    orders = spark.table(f"{DB}.silver_orders")
    assert orders.filter("coupon_code IS NOT NULL").count() == expected(DAYS)["coupon_orders"] > 0
    first_day = f"O{SCHEMA_CHANGE_BATCH:03d}"                                 # earlier files have no such field
    assert orders.filter(f"order_id < '{first_day}' AND coupon_code IS NOT NULL").count() == 0


def test_erased_customer_is_gone_from_every_table(run):
    spark, _, _ = run
    exp = expected(DAYS)
    assert len(exp["erased"]) == 1 and expected(DELETION_BATCH)["history"].get(exp["erased"][0])  # had data
    cid = exp["erased"][0]
    for t in PII_TABLES:
        assert spark.table(f"{DB}.{t}").filter(f"trim(customer_id) = '{cid}'").count() == 0, t
    assert spark.table(f"{DB}.gold_customer_value").filter(f"customer_id = '{cid}'").count() == 0
    registry = spark.table(f"{DB}.{REGISTRY}")
    assert registry.count() == 1 and cid not in str(registry.collect())         # only a hash is kept


def test_run_metrics_and_quality_gate(run):
    spark, _, metrics = run
    runs = spark.table(f"{DB}.pipeline_runs").orderBy("batch").collect()
    assert [r["batch"] for r in runs] == list(range(DAYS))
    assert all(r["gate_passed"] and r["reconciled"] for r in runs)
    assert all(0 < r["quarantine_rate"] < 0.05 and r["top_failed_rule"] for r in runs)
    assert all(r["unexpected_columns"] is None for r in runs)                   # coupon_code is in the contract
    assert [r["gold_mode"] for r in runs] == ["full"] + ["incremental"] * (DAYS - 1)
    assert runs[-1]["erased_customers"] == 1
    total_dates = spark.table(f"{DB}.gold_daily_city_sales").select("order_date").distinct().count()
    assert 0 < metrics[-1]["gold_dates_recomputed"] < total_dates  # last day: only some dates


def test_incremental_gold_equals_a_full_rebuild(run):
    spark, _, _ = run
    for name, full in full_gold_frames(spark, DB).items():
        assert compare_tables(spark.table(f"{DB}.{name}"), full) == (0, 0), name


def test_replaying_a_day_changes_nothing(run):
    spark, landing, _ = run
    before = _snapshot(spark)
    run_day(spark, landing, DAYS - 1)                                         # the same files again
    assert _snapshot(spark) == before


def test_vacuum_makes_the_erasure_final(run):
    """Until VACUUM, time travel can still read the erased customer's old rows."""
    spark, _, _ = run
    cid = expected(DAYS)["erased"][0]
    table = f"{DB}.silver_orders"
    versions = sorted(r["version"] for r in spark.sql(f"DESCRIBE HISTORY {table}").collect())

    def old_rows(v):
        return spark.read.option("versionAsOf", v).table(table).filter(f"customer_id = '{cid}'").count()

    old = next(v for v in versions if old_rows(v) > 0)
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    try:
        purge_erased_files(spark, DB, retain_hours=0)
    finally:
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")
    with pytest.raises(Exception) as err:  # noqa: B017 - Spark raises a JVM-wrapped error type
        old_rows(old)
    assert re.search(r"(?i)exist|not found|no such file", str(err.value))     # the old files are gone
