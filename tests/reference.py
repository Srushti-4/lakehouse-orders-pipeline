"""A plain-Python model of what the pipeline should produce, written independently of the Spark code.

The end-to-end test compares the Spark + Delta pipeline with this model. Its numbers also go in the README
and on the portfolio page.
"""
from __future__ import annotations

from datetime import datetime

from lakehouse.generate import make_batch, make_deletions
from lakehouse.quality import ORDER_STATUSES


def _ts(v):
    try:
        return datetime.strptime(str(v), "%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError):
        return None


def valid_order(o: dict) -> bool:
    return (o.get("order_id") is not None and o.get("customer_id") is not None and int(o["quantity"]) > 0
            and float(o["unit_price"]) >= 0 and _ts(o["order_ts"]) is not None and o["status"] in ORDER_STATUSES)


def expected(batches: int) -> dict:
    deleted = {d["customer_id"] for b in range(batches) for d in make_deletions(b)}
    events, versions = {}, {}
    bad = raw_orders = raw_customers = 0
    for b in range(batches):
        orders, customers = make_batch(b)
        orders = [o for o in orders if o["customer_id"] not in deleted]          # erased everywhere
        customers = [c for c in customers if c["customer_id"] not in deleted]
        raw_orders, raw_customers = raw_orders + len(orders), raw_customers + len(customers)
        for o in orders:
            if not valid_order(o):
                bad += 1
                continue
            cur = events.get(o["order_id"])
            if cur is None or _ts(o["updated_at"]) > _ts(cur["updated_at"]):
                events[o["order_id"]] = o
        for c in sorted(customers, key=lambda c: c["updated_at"]):
            hist = versions.setdefault(c["customer_id"], [])
            attrs = (c["name"], c["city"], c["segment"])
            if not hist:
                hist.append((attrs, c["updated_at"]))
            elif c["updated_at"] > hist[-1][1] and attrs != hist[-1][0]:
                hist.append((attrs, c["updated_at"]))
    revenue = sum(round(int(o["quantity"]) * float(o["unit_price"]), 2)
                  for o in events.values() if o["status"] not in ("cancelled", "returned"))
    return {
        "bronze_orders": raw_orders, "bronze_customers": raw_customers,
        "quarantined_orders": bad,
        "silver_orders": len(events),
        "status": {k: v["status"] for k, v in events.items()},
        "coupon_orders": sum(1 for o in events.values() if o.get("coupon_code")),
        "customers": len(versions),
        "dim_rows": sum(len(h) for h in versions.values()),
        "moved_customers": sum(1 for h in versions.values() if len(h) > 1),
        "current_city": {k: h[-1][0][1] for k, h in versions.items()},
        "history": {k: [v[0][1] for v in h] for k, h in versions.items()},
        "erased": sorted(deleted),
        "revenue": round(revenue, 2),
    }
