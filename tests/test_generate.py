import json

from lakehouse.generate import (
    DELETION_BATCH,
    ORDERS_PER_BATCH,
    SCHEMA_CHANGE_BATCH,
    make_batch,
    make_deletions,
    write_batch,
)
from lakehouse.transforms import split_orders


def test_batches_are_deterministic():
    assert make_batch(3) == make_batch(3)


def test_batch_contains_the_planted_problems():
    orders, customers = make_batch(2)
    ids = [o["order_id"] for o in orders]
    assert len(ids) - len(set(ids)) >= 5                                    # duplicates and status updates
    assert any(o["order_id"] is None for o in orders)                       # missing id
    assert any(o["quantity"] == 0 for o in orders)                          # zero quantity
    assert any(o["status"] not in ("placed", "shipped", "delivered", "cancelled") for o in orders)
    assert any(o["status"] != "placed" and o["order_id"].startswith("O001") for o in orders if o["order_id"])
    assert any(c.get("_stale") for c in customers)                          # out-of-order customer update
    assert sum(1 for o in orders if o["order_id"] and o["order_ts"] < "2025-06-03") >= 3   # late orders


def test_customer_moves_change_city():
    _, day0 = make_batch(0)
    _, day1 = make_batch(1)
    before = {c["customer_id"]: c["city"] for c in day0}
    moved = [c for c in day1 if c["customer_id"] in before and not c.get("_stale")
             and c["city"] != before[c["customer_id"]]]
    assert len(moved) == 4


def test_write_batch_and_quality_rules(tmp_path, spark):
    n_orders, n_customers = write_batch(tmp_path, 1)
    lines = (tmp_path / "orders" / "batch_0001.json").read_text().splitlines()
    assert len(lines) == n_orders and (tmp_path / "customers" / "batch_0001.csv").exists()
    raw = spark.createDataFrame([{k: (None if v is None else str(v)) for k, v in json.loads(x).items()}
                                 for x in lines])
    good, bad = split_orders(raw)
    assert bad.count() == 4                                                  # the four planted bad records
    assert good.count() == n_orders - 4 and good.select("order_id").distinct().count() >= ORDERS_PER_BATCH


def test_schema_change_and_erasure_request_arrive_on_their_days(tmp_path):
    assert not any("coupon_code" in o for o in make_batch(SCHEMA_CHANGE_BATCH - 1)[0])
    later = make_batch(SCHEMA_CHANGE_BATCH)[0]
    assert any(o.get("coupon_code") for o in later) and any(o.get("coupon_code") is None for o in later)
    assert [b for b in range(6) if make_deletions(b)] == [DELETION_BATCH]
    write_batch(tmp_path, 0)
    assert (tmp_path / "deletions" / "batch_0000.csv").read_text().strip() == "customer_id,requested_at"
