"""Pipeline helpers that need no table writes: the quality gate, schema-drift detection, the silver
contract for the new coupon_code column, and the table comparison used to check notebooks vs Lakeflow."""
import pytest

from lakehouse.pipeline import choose_strategy, gate_failures, unexpected_columns
from lakehouse.transforms import compare_tables, parse_orders

COLS = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "order_ts", "status", "updated_at"]
ROW = ("O1", "C1", "P01", "2", "10.5", "2025-06-01 10:00:00", "placed", "2025-06-01 10:00:00")


def test_gate_passes_a_normal_batch():
    assert gate_failures({"quarantine_rate": 0.023, "reconciled": True}) == []


def test_gate_fails_on_too_many_bad_rows_or_broken_reconciliation():
    reasons = gate_failures({"quarantine_rate": 0.12, "reconciled": False}, max_quarantine_rate=0.05)
    assert len(reasons) == 2 and "12.0% > 5.0%" in reasons[0]


def test_gold_strategy_follows_the_share_of_keys_changed():
    assert choose_strategy(2, 61) == "incremental"               # 3% of dates
    assert choose_strategy(50_628, 500_000) == "full"            # 10% of customers: rebuilding was faster
    assert choose_strategy(0, 100) == "none"
    assert choose_strategy(10, 100, max_share=0.2) == "incremental"
    assert choose_strategy(3, 2, max_share=1.0) == "incremental"  # new keys: changed > total, still allowed
    assert choose_strategy(3, 2) == "full"


def test_unexpected_columns_ignores_contract_and_metadata():
    cols = COLS + ["coupon_code", "_source_file", "_ingested_at", "_rescued_data", "gift_wrap"]
    assert unexpected_columns(cols) == ["gift_wrap"]


def test_coupon_code_is_null_for_files_without_it(spark):
    old = parse_orders(spark.createDataFrame([ROW], ", ".join(f"{c} string" for c in COLS))).first()
    new = parse_orders(spark.createDataFrame([ROW + (" SAVE10 ",)],
                                             ", ".join(f"{c} string" for c in COLS + ["coupon_code"]))).first()
    assert old["coupon_code"] is None and new["coupon_code"] == "SAVE10"


def test_compare_tables(spark):
    a = spark.createDataFrame([(1, "x"), (2, "y"), (2, "y")], "id int, v string")
    b = spark.createDataFrame([("y", 2), ("x", 1), ("z", 3)], "v string, id int")      # column order ignored
    assert compare_tables(a, a) == (0, 0)
    assert compare_tables(a, b) == (1, 1)                                               # duplicate y vs extra z
    with pytest.raises(ValueError):
        compare_tables(a, a.withColumnRenamed("v", "w"))
