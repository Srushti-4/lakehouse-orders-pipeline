"""Delta Lake MERGE behaviour: idempotent order upserts and SCD Type 2 history (runs in CI)."""
from datetime import datetime

from lakehouse.merge import merge_orders, merge_scd2
from lakehouse.transforms import parse_orders

ORDER_COLS = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "order_ts", "status", "updated_at"]
CUST = "customer_id string, name string, city string, segment string, updated_at timestamp"


def _orders(spark, rows):
    raw = spark.createDataFrame([tuple(str(v) for v in r) for r in rows], ", ".join(f"{c} string" for c in ORDER_COLS))
    return parse_orders(raw)


def _status(spark, table):
    return {r["order_id"]: r["status"] for r in spark.table(table).collect()}


def test_merge_orders_upserts_and_never_rolls_back(delta):
    t = "silver_orders_t"
    placed = ("O1", "C1", "P01", 1, 10, "2025-06-01 10:00:00", "placed", "2025-06-01 10:00:00")
    shipped = ("O1", "C1", "P01", 1, 10, "2025-06-01 10:00:00", "shipped", "2025-06-02 10:00:00")
    other = ("O2", "C2", "P01", 1, 10, "2025-06-01 11:00:00", "placed", "2025-06-01 11:00:00")

    merge_orders(_orders(delta, [placed, other, other]), t)          # duplicates in one batch
    assert _status(delta, t) == {"O1": "placed", "O2": "placed"}
    merge_orders(_orders(delta, [shipped]), t)
    merge_orders(_orders(delta, [shipped]), t)                       # replayed batch: no change
    merge_orders(_orders(delta, [placed]), t)                        # late, older event: ignored
    assert _status(delta, t) == {"O1": "shipped", "O2": "placed"}
    assert delta.table(t).count() == 2


def _cust(spark, rows):
    return spark.createDataFrame(rows, CUST)


def _versions(spark, table, cid):
    return [(r["city"], r["start_ts"], r["end_ts"], r["is_current"])
            for r in spark.table(table).filter(f"customer_id = '{cid}'").orderBy("start_ts").collect()]


def test_scd2_history_and_idempotency(delta):
    t = "dim_customer_t"
    d0, d1, d2 = datetime(2025, 1, 1), datetime(2025, 6, 2), datetime(2025, 6, 5)
    merge_scd2(_cust(delta, [("C1", "Asha", "Pune", "consumer", d0), ("C2", "Ravi", "Delhi", "business", d0)]), t)
    assert _versions(delta, t, "C1") == [("Pune", d0, None, True)]

    move = _cust(delta, [("C1", "Asha", "Mumbai", "consumer", d1)])
    merge_scd2(move, t)
    merge_scd2(move, t)                                               # replay: no new version
    assert _versions(delta, t, "C1") == [("Pune", d0, d1, False), ("Mumbai", d1, None, True)]

    merge_scd2(_cust(delta, [("C1", "Asha", "Kolkata", "consumer", datetime(2024, 11, 1)),   # stale: ignored
                             ("C2", "Ravi", "Delhi", "business", d2),                       # unchanged: ignored
                             ("C3", "Meera", "Chennai", "consumer", d2)]), t)              # new: inserted
    assert _versions(delta, t, "C1") == [("Pune", d0, d1, False), ("Mumbai", d1, None, True)]
    assert _versions(delta, t, "C2") == [("Delhi", d0, None, True)]
    assert _versions(delta, t, "C3") == [("Chennai", d2, None, True)]
    current = delta.table(t).filter("is_current").groupBy("customer_id").count().filter("count > 1").count()
    assert current == 0


def test_scd2_two_changes_in_one_batch_keeps_latest(delta):
    t = "dim_customer_t2"
    d0 = datetime(2025, 1, 1)
    merge_scd2(_cust(delta, [("C1", "Asha", "Pune", "consumer", d0)]), t)
    merge_scd2(_cust(delta, [("C1", "Asha", "Mumbai", "consumer", datetime(2025, 6, 1)),
                             ("C1", "Asha", "Delhi", "consumer", datetime(2025, 6, 3))]), t)
    assert [v[0] for v in _versions(delta, t, "C1")] == ["Pune", "Delhi"]
