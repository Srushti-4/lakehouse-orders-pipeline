"""End to end on local Spark + Delta: three days of generated data through bronze -> silver -> gold.

Runs the same functions the notebooks call (lakehouse.pipeline) and checks the result against an
independent plain-Python model (tests/reference.py), then replays a day and checks nothing changes.
Runs in CI (needs delta-spark and a writable filesystem).
"""
from decimal import Decimal

import pytest
from reference import expected

from lakehouse.generate import write_batch
from lakehouse.pipeline import build_gold, read_landing_batch, reconcile, silver_customers_batch, silver_orders_batch

DAYS = 3
DB = "e2e"


def _snapshot(spark):
    return {t: sorted(map(str, spark.table(f"{DB}.{t}").drop("_ingested_at", "_quarantined_at").collect()))
            for t in ("silver_orders", "dim_customer", "gold_daily_city_sales", "gold_customer_value")}


@pytest.fixture(scope="module")
def run(tmp_path_factory, request):
    spark = request.getfixturevalue("delta")
    landing = str(tmp_path_factory.mktemp("landing"))
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    for day in range(DAYS):
        write_batch(landing, day)
        orders, customers = read_landing_batch(spark, landing, day)
        silver_orders_batch(orders, DB)
        silver_customers_batch(customers, DB)
        build_gold(spark, DB)
    return spark, landing


def test_layers_match_the_reference_model(run):
    spark, _ = run
    exp = expected(DAYS)
    orders = spark.table(f"{DB}.silver_orders")
    assert orders.count() == exp["silver_orders"]
    assert {r["order_id"]: r["status"] for r in orders.select("order_id", "status").collect()} == exp["status"]
    assert spark.table(f"{DB}.silver_orders_quarantine").count() == exp["quarantined_orders"]
    revenue = (spark.table(f"{DB}.gold_daily_city_sales").groupBy().sum("revenue").first()[0])
    assert revenue == Decimal(str(exp["revenue"])).quantize(Decimal("0.01"))


def test_scd2_history_matches_the_reference_model(run):
    spark, _ = run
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
    spark, _ = run
    checks = reconcile(spark, DB)
    assert all(checks.values()), checks


def test_replaying_a_day_changes_nothing(run):
    spark, landing = run
    before = _snapshot(spark)
    orders, customers = read_landing_batch(spark, landing, DAYS - 1)          # the same files again
    silver_orders_batch(orders, DB)
    silver_customers_batch(customers, DB)
    build_gold(spark, DB)
    assert _snapshot(spark) == before
