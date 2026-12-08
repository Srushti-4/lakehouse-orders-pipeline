"""Synthetic source data: one batch = one day of order events plus customer changes (CDC).

Each batch deliberately contains the problems a real pipeline has to handle:
  - duplicate order events (the same event sent twice),
  - status updates for earlier orders (placed -> shipped -> delivered / cancelled),
  - late orders (placed two days before the batch date),
  - bad records (missing id, zero quantity, unknown status, unparseable timestamp),
  - customer changes (a customer moves city), new customers, unchanged re-sends and stale
    (out-of-order) updates that must not overwrite newer data,
  - a schema change: from SCHEMA_CHANGE_BATCH on, orders carry a new `coupon_code` field,
  - a GDPR erasure request: in DELETION_BATCH a customer asks to be deleted (landing/deletions/).
Deterministic: the same batch number always gives the same data.
"""
from __future__ import annotations

import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

CITIES = ["Bengaluru", "Mumbai", "Delhi", "Chennai", "Hyderabad", "Pune"]
SEGMENTS = ["consumer", "business"]
PRODUCTS = {f"P{i:02d}": round(99 + i * 37.5, 2) for i in range(1, 13)}
FIRST_DAY = datetime(2025, 6, 1)
INITIAL_CUSTOMERS = 40
ORDERS_PER_BATCH = 150
SCHEMA_CHANGE_BATCH = 2          # day 3: the source starts sending coupon_code
DELETION_BATCH = 3               # day 4: one customer asks to be erased
COUPONS = ["SAVE10", "FESTIVE", "NEWUSER"]


def _fmt(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%d %H:%M:%S")


def _customer(i: int, rng: random.Random) -> dict:
    return {"customer_id": f"C{i:03d}", "name": f"Customer {i:03d}",
            "city": rng.choice(CITIES), "segment": rng.choice(SEGMENTS)}


def _state_before(batch: int) -> dict[str, dict]:
    """Customer attributes as of the end of the previous batch (replays earlier batches' changes)."""
    state: dict[str, dict] = {}
    for b in range(batch):
        for c in make_batch(b, _state=state)[1]:
            if c.get("_stale"):
                continue
            state[c["customer_id"]] = {k: c[k] for k in ("customer_id", "name", "city", "segment")}
    return state


def make_batch(batch: int, _state: dict | None = None) -> tuple[list[dict], list[dict]]:
    """(order events, customer records) for one batch. Customer records with `_stale` are out of order."""
    rng = random.Random(1000 + batch)
    day = FIRST_DAY + timedelta(days=batch)
    state = _state_before(batch) if _state is None else dict(_state)

    customers: list[dict] = []
    if batch == 0:
        for i in range(1, INITIAL_CUSTOMERS + 1):
            customers.append({**_customer(i, rng), "updated_at": _fmt(FIRST_DAY - timedelta(days=30))})
    else:
        ids = sorted(state)
        for cid in rng.sample(ids, 4):                                   # moved city
            old = state[cid]
            city = rng.choice([c for c in CITIES if c != old["city"]])
            customers.append({**old, "city": city, "updated_at": _fmt(day + timedelta(hours=rng.randint(0, 11)))})
        for i in range(len(ids) + 1, len(ids) + 3):                      # new customers
            customers.append({**_customer(i, rng), "updated_at": _fmt(day)})
        cid = rng.choice(ids)                                            # unchanged re-send
        customers.append({**state[cid], "updated_at": _fmt(day + timedelta(hours=1))})
        cid = rng.choice(ids)                                            # stale, out-of-order update
        customers.append({**state[cid], "city": "Kolkata", "updated_at": _fmt(FIRST_DAY - timedelta(days=60)),
                          "_stale": True})
    known = sorted(set(state) | {c["customer_id"] for c in customers})

    orders: list[dict] = []
    coupons = random.Random(7000 + batch)                                # separate stream: other data unchanged
    for i in range(ORDERS_PER_BATCH):
        product = rng.choice(list(PRODUCTS))
        late = i < 3 and batch >= 2
        placed = day - timedelta(days=2 if late else 0) + timedelta(seconds=rng.randint(12 * 3600, 23 * 3600))
        orders.append({"order_id": f"O{batch:03d}{i:04d}", "customer_id": rng.choice(known),
                       "product_id": product, "quantity": rng.randint(1, 5), "unit_price": PRODUCTS[product],
                       "order_ts": _fmt(placed), "status": "placed", "updated_at": _fmt(placed)})
        if batch >= SCHEMA_CHANGE_BATCH:                                 # new column in the source
            orders[-1]["coupon_code"] = coupons.choice([None, None, *COUPONS])
    if batch > 0 and _state is None:                                     # status updates to yesterday's orders
        prev = make_batch(batch - 1, _state=_state_before(batch - 1))[0]
        pool = sorted({o["order_id"]: o for o in prev if o["order_id"] and o["order_id"][-4:].isdigit()
                       and int(o["order_id"][-4:]) < ORDERS_PER_BATCH}.items())
        for _, o in rng.sample(pool, min(15, len(pool))):
            status = rng.choice(["shipped", "delivered", "cancelled"])
            orders.append({**o, "status": status, "updated_at": _fmt(day + timedelta(hours=rng.randint(1, 10)))})
    orders += [dict(o) for o in rng.sample(orders[:ORDERS_PER_BATCH], 5)]  # exact duplicates
    bad = orders[0]
    orders += [
        {**bad, "order_id": None, "order_ts": _fmt(day)},
        {**bad, "order_id": f"O{batch:03d}9001", "quantity": 0},
        {**bad, "order_id": f"O{batch:03d}9002", "status": "lost_in_transit"},
        {**bad, "order_id": f"O{batch:03d}9003", "order_ts": "not-a-date"},
    ]
    rng.shuffle(orders)
    return orders, customers


def make_deletions(batch: int) -> list[dict]:
    """GDPR erasure requests in this batch: one customer who has moved city (so has SCD2 history)."""
    if batch != DELETION_BATCH:
        return []
    state, (_, day0) = _state_before(batch), make_batch(0)
    first_city = {c["customer_id"]: c["city"] for c in day0}
    moved = sorted(c for c in state if c in first_city and state[c]["city"] != first_city[c])
    cid = random.Random(5000 + batch).choice(moved)
    return [{"customer_id": cid, "requested_at": _fmt(FIRST_DAY + timedelta(days=batch, hours=9))}]


def write_batch(landing: str | Path, batch: int) -> tuple[int, int]:
    """Writes landing/orders/batch_NNNN.json (JSON lines), landing/customers/batch_NNNN.csv and
    landing/deletions/batch_NNNN.csv (header only when there are no requests)."""
    orders, customers = make_batch(batch)
    root = Path(landing)
    (root / "orders").mkdir(parents=True, exist_ok=True)
    (root / "customers").mkdir(parents=True, exist_ok=True)
    (root / "deletions").mkdir(parents=True, exist_ok=True)
    with open(root / "orders" / f"batch_{batch:04d}.json", "w", encoding="utf-8") as f:
        f.writelines(json.dumps(o) + "\n" for o in orders)
    with open(root / "customers" / f"batch_{batch:04d}.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["customer_id", "name", "city", "segment", "updated_at"],
                           extrasaction="ignore")
        w.writeheader()
        w.writerows(customers)
    with open(root / "deletions" / f"batch_{batch:04d}.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["customer_id", "requested_at"])
        w.writeheader()
        w.writerows(make_deletions(batch))
    return len(orders), len(customers)
