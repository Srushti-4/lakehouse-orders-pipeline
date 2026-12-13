"""The Unity Catalog policy logic, run on local Spark with the identity checks replaced by literals."""
from datetime import datetime, timedelta

from lakehouse.governance import REGION_ACCESS, mask_body, policy_statements, row_filter_body
from lakehouse.monitoring import freshness_failures, latest_batch

CITIES = ["Bengaluru", "Chennai", "Delhi", "Hyderabad", "Mumbai", "Pune"]


def _customers(spark):
    spark.createDataFrame([(f"C{i}", f"Customer {i}", c) for i, c in enumerate(CITIES)],
                          "customer_id string, name string, city string").createOrReplaceTempView("customers")
    spark.createDataFrame([(g, c) for g, cs in REGION_ACCESS.items() for c in cs],
                          "group_name string, city string").createOrReplaceTempView("region_access")


def test_name_mask(spark):
    _customers(spark)
    masked = {r[0] for r in spark.sql(f"SELECT {mask_body('name', 'false')} FROM customers").collect()}
    real = {r[0] for r in spark.sql(f"SELECT {mask_body('name', 'true')} FROM customers").collect()}
    assert masked == {"C***"} and real == {f"Customer {i}" for i in range(len(CITIES))}


def _visible(spark, admin: str, my_group: str):
    cond = row_filter_body("c.city", admin, "region_access", f"m.group_name = '{my_group}'")
    return sorted(r[0] for r in spark.sql(f"SELECT c.city FROM customers c WHERE {cond}").collect())


def test_row_filter_by_region(spark):
    _customers(spark)
    assert _visible(spark, "false", "analysts_west") == ["Mumbai", "Pune"]
    assert _visible(spark, "false", "analysts_south") == ["Bengaluru", "Chennai", "Hyderabad"]
    assert _visible(spark, "false", "marketing") == []                       # not mapped: sees nothing
    assert _visible(spark, "true", "marketing") == sorted(CITIES)             # admins see everything


def test_policy_statements():
    sql = policy_statements("workspace.lakehouse", "o'brien@example.com")
    joined = "\n".join(sql)
    assert "current_user() = 'o''brien@example.com'" in joined                # owner quoted safely
    assert "ALTER TABLE workspace.lakehouse.dim_customer ALTER COLUMN name SET MASK" in joined
    assert "SET ROW FILTER workspace.lakehouse.city_filter ON (city)" in joined
    assert sum("SET TAGS" in s for s in sql) == 5


def test_latest_batch(spark):
    df = spark.createDataFrame([("dbfs:/Volumes/w/l/landing/orders/batch_0002.json",),
                                ("dbfs:/Volumes/w/l/landing/orders/batch_0010.json",)], "_source_file string")
    assert latest_batch(df) == 10


def test_freshness():
    now = datetime(2025, 6, 10, 8)
    assert freshness_failures(now - timedelta(hours=3), now, 24) == []
    assert "30.0 h old" in freshness_failures(now - timedelta(hours=30), now, 24)[0]
    assert freshness_failures(None, now, 24) == ["no files have ever arrived"]
