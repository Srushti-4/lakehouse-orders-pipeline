"""Data-quality rules, written once and used by both the notebooks and the Lakeflow (DLT) pipeline.

Each rule is a SQL boolean expression that must be true for a good row. A NULL result counts as a failure.
"""

# Columns each source is expected to send (the silver contract). Anything else is reported as unexpected.
ORDER_COLUMNS = ("order_id", "customer_id", "product_id", "quantity", "unit_price", "order_ts", "status",
                 "updated_at", "coupon_code")
CUSTOMER_COLUMNS = ("customer_id", "name", "city", "segment", "updated_at")

# Quality gate defaults: the job fails if more than this share of a batch's orders is quarantined.
MAX_QUARANTINE_RATE = 0.05

ORDER_STATUSES = ("placed", "shipped", "delivered", "cancelled", "returned")

ORDER_RULES = {
    "order_id_present": "order_id IS NOT NULL",
    "customer_id_present": "customer_id IS NOT NULL",
    "quantity_positive": "quantity > 0",
    "price_not_negative": "unit_price >= 0",
    "order_ts_valid": "order_ts IS NOT NULL",
    "status_known": "status IN (" + ", ".join(f"'{s}'" for s in ORDER_STATUSES) + ")",
}

CUSTOMER_RULES = {
    "customer_id_present": "customer_id IS NOT NULL",
    "updated_at_valid": "updated_at IS NOT NULL",
    "city_present": "city IS NOT NULL AND trim(city) <> ''",
}
