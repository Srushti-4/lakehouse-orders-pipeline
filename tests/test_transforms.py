from datetime import datetime
from decimal import Decimal

from lakehouse.quality import ORDER_RULES
from lakehouse.transforms import (
    gold_customer_value,
    gold_daily_city_sales,
    latest_per_key,
    orders_with_customer_version,
    parse_orders,
    split_customers,
    split_orders,
)

ORDER_COLS = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "order_ts", "status", "updated_at"]


def _raw_orders(spark, rows):
    return spark.createDataFrame([tuple(None if v is None else str(v) for v in r) for r in rows],
                                 ", ".join(f"{c} string" for c in ORDER_COLS))


GOOD = ("O1", "C1", "P01", 2, 10.5, "2025-06-01 10:00:00", "placed", "2025-06-01 10:00:00")


def test_parse_orders_types_and_amount(spark):
    row = parse_orders(_raw_orders(spark, [GOOD])).first()
    assert row["quantity"] == 2 and row["unit_price"] == Decimal("10.50") and row["amount"] == Decimal("21.00")
    assert row["order_ts"] == datetime(2025, 6, 1, 10, 0) and row["status"] == "placed"


def test_bad_rows_are_quarantined_with_reasons(spark):
    rows = [GOOD,
            (None, "C1", "P01", 1, 5, "2025-06-01 10:00:00", "placed", "2025-06-01 10:00:00"),
            ("O3", "C1", "P01", 0, 5, "2025-06-01 10:00:00", "placed", "2025-06-01 10:00:00"),
            ("O4", "C1", "P01", "two", 5, "not-a-date", "LOST", "2025-06-01 10:00:00")]
    good, bad = split_orders(_raw_orders(spark, rows))
    assert [r["order_id"] for r in good.collect()] == ["O1"]
    reasons = {r["order_id"]: set(r["_dq_failures"]) for r in bad.collect()}
    assert reasons[None] == {"order_id_present"}
    assert reasons["O3"] == {"quantity_positive"}
    assert reasons["O4"] == {"quantity_positive", "order_ts_valid", "status_known"}   # 'two' -> NULL, not a crash
    assert set().union(*reasons.values()) <= set(ORDER_RULES)


def test_latest_per_key_keeps_newest_event(spark):
    rows = [GOOD, GOOD,
            ("O1", "C1", "P01", 2, 10.5, "2025-06-01 10:00:00", "shipped", "2025-06-02 09:00:00")]
    latest = latest_per_key(parse_orders(_raw_orders(spark, rows)), ["order_id"], "updated_at").collect()
    assert len(latest) == 1 and latest[0]["status"] == "shipped"


def test_customer_rules(spark):
    raw = spark.createDataFrame([("C1", "Asha", " bengaluru ", "Consumer", "2025-06-01 00:00:00"),
                                 ("C2", "Ravi", "", "consumer", "2025-06-01 00:00:00")],
                                "customer_id string, name string, city string, segment string, updated_at string")
    good, bad = split_customers(raw)
    g = good.first()
    assert (g["city"], g["segment"]) == ("Bengaluru", "consumer")
    assert bad.first()["_dq_failures"] == ["city_present"]


def _dim(spark):
    return spark.createDataFrame([
        ("C1", "Asha", "Pune", "consumer", datetime(2025, 1, 1), datetime(2025, 6, 2), False),
        ("C1", "Asha", "Mumbai", "consumer", datetime(2025, 6, 2), None, True),
        ("C2", "Ravi", "Delhi", "business", datetime(2025, 1, 1), None, True),
    ], "customer_id string, name string, city string, segment string, start_ts timestamp, end_ts timestamp, "
       "is_current boolean")


def _orders(spark):
    rows = [("O1", "C1", "P01", 1, 100, "2025-06-01 10:00:00", "delivered", "2025-06-01 10:00:00"),
            ("O2", "C1", "P01", 2, 100, "2025-06-02 10:00:00", "placed", "2025-06-02 10:00:00"),
            ("O3", "C2", "P01", 1, 50, "2025-06-02 11:00:00", "cancelled", "2025-06-02 12:00:00"),
            ("O4", "C9", "P01", 1, 10, "2025-06-02 12:00:00", "placed", "2025-06-02 12:00:00")]
    return parse_orders(_raw_orders(spark, rows))


def test_point_in_time_join_uses_city_at_order_time(spark):
    cities = {r["order_id"]: r["city"] for r in orders_with_customer_version(_orders(spark), _dim(spark)).collect()}
    assert cities == {"O1": "Pune", "O2": "Mumbai", "O3": "Delhi", "O4": "Unknown"}


def test_gold_daily_sales_excludes_cancelled_revenue(spark):
    daily = {(str(r["order_date"]), r["city"]): (r["orders"], r["completed_orders"], r["revenue"])
             for r in gold_daily_city_sales(orders_with_customer_version(_orders(spark), _dim(spark))).collect()}
    assert daily == {("2025-06-01", "Pune"): (1, 1, Decimal("100.00")),
                     ("2025-06-02", "Mumbai"): (1, 1, Decimal("200.00")),
                     ("2025-06-02", "Delhi"): (1, 0, Decimal("0.00")),
                     ("2025-06-02", "Unknown"): (1, 1, Decimal("10.00"))}


def test_gold_customer_value_uses_current_city(spark):
    value = {r["customer_id"]: (r["city"], r["orders"], r["revenue"])
             for r in gold_customer_value(_orders(spark), _dim(spark)).collect()}
    assert value == {"C1": ("Mumbai", 2, Decimal("300.00")), "C2": ("Delhi", 0, Decimal("0.00"))}
