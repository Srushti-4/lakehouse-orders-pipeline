"""Pure DataFrame transformations for the silver and gold layers.

No table reads or writes here, so every function runs the same in a notebook, in the Lakeflow pipeline
and in a local unit test. Casts use try_cast / try_to_timestamp: bad source values become NULL and are
caught by the data-quality rules instead of failing the whole batch.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .quality import CUSTOMER_RULES, ORDER_RULES

META = ("_source_file", "_ingested_at")
CANCELLED = ("cancelled", "returned")


def _text(c: str):
    return F.nullif(F.trim(F.col(c).cast("string")), F.lit(""))


def _ts(c: str):
    return F.expr(f"try_to_timestamp(CAST({c} AS STRING))")


def parse_orders(raw: DataFrame) -> DataFrame:
    """Raw bronze orders -> typed columns plus amount. Keeps ingestion metadata when present.

    Silver has a fixed contract: coupon_code (added to the source on day 3) is part of it and is NULL for
    older files that don't have the field; any other new source column stays in bronze until it is added here.
    """
    coupon = _text("coupon_code") if "coupon_code" in raw.columns else F.lit(None).cast("string")
    return raw.select(
        _text("order_id").alias("order_id"),
        _text("customer_id").alias("customer_id"),
        _text("product_id").alias("product_id"),
        F.expr("try_cast(quantity AS INT)").alias("quantity"),
        F.expr("try_cast(unit_price AS DECIMAL(10,2))").alias("unit_price"),
        _ts("order_ts").alias("order_ts"),
        F.lower(_text("status")).alias("status"),
        coupon.alias("coupon_code"),
        _ts("updated_at").alias("updated_at"),
        *[c for c in META if c in raw.columns],
    ).withColumn("amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)"))


def parse_customers(raw: DataFrame) -> DataFrame:
    return raw.select(
        _text("customer_id").alias("customer_id"),
        _text("name").alias("name"),
        F.initcap(_text("city")).alias("city"),
        F.lower(_text("segment")).alias("segment"),
        _ts("updated_at").alias("updated_at"),
        *[c for c in META if c in raw.columns],
    )


def with_dq_failures(df: DataFrame, rules: dict[str, str]) -> DataFrame:
    """Adds `_dq_failures`: the names of the rules this row breaks (empty array = good row)."""
    checks = [F.when(~F.coalesce(F.expr(expr), F.lit(False)), F.lit(name)) for name, expr in rules.items()]
    return df.withColumn("_dq_failures", F.filter(F.array(*checks), lambda x: x.isNotNull()))


def split_valid(df: DataFrame, rules: dict[str, str]) -> tuple[DataFrame, DataFrame]:
    """(good rows, quarantined rows with the reasons in `_dq_failures`)."""
    checked = with_dq_failures(df, rules)
    good = checked.filter(F.size("_dq_failures") == 0).drop("_dq_failures")
    bad = checked.filter(F.size("_dq_failures") > 0)
    return good, bad


def split_orders(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    return split_valid(parse_orders(raw), ORDER_RULES)


def split_customers(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    return split_valid(parse_customers(raw), CUSTOMER_RULES)


def latest_per_key(df: DataFrame, keys: list[str], order_by: str) -> DataFrame:
    """Keeps the newest row per key (duplicates and re-sent records collapse to one)."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_by).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def orders_with_customer_version(orders: DataFrame, dim: DataFrame,
                                 start: str = "start_ts", end: str = "end_ts") -> DataFrame:
    """Point-in-time join: each order gets the customer's city and segment *as they were when it was placed*,
    from the SCD Type 2 dimension. Orders with no matching version get 'Unknown'."""
    d = dim.select("customer_id", "city", "segment", F.col(start).alias("_start"), F.col(end).alias("_end"))
    o = orders.alias("o")
    cond = ((F.col("o.customer_id") == d["customer_id"]) & (F.col("o.order_ts") >= d["_start"])
            & (d["_end"].isNull() | (F.col("o.order_ts") < d["_end"])))
    return (o.join(d, cond, "left")
            .select("o.*", F.coalesce(d["city"], F.lit("Unknown")).alias("city"),
                    F.coalesce(d["segment"], F.lit("unknown")).alias("segment")))


def gold_daily_city_sales(orders_with_city: DataFrame) -> DataFrame:
    """Daily revenue per city (city at order time). Cancelled and returned orders count, but add no revenue."""
    kept = ~F.col("status").isin(*CANCELLED)
    return (orders_with_city
            .groupBy(F.to_date("order_ts").alias("order_date"), "city")
            .agg(F.count("*").alias("orders"),
                 F.count_if(kept).alias("completed_orders"),
                 F.coalesce(F.sum(F.when(kept, F.col("amount"))), F.lit(0)).cast("decimal(14,2)").alias("revenue"),
                 F.countDistinct("customer_id").alias("customers"))
            .orderBy("order_date", "city"))


def gold_customer_value(orders: DataFrame, dim: DataFrame, current: str = "is_current") -> DataFrame:
    """One row per customer: current city and segment, first and last order, orders and revenue."""
    kept = ~F.col("status").isin(*CANCELLED)
    stats = orders.groupBy("customer_id").agg(
        F.min("order_ts").alias("first_order_ts"), F.max("order_ts").alias("last_order_ts"),
        F.count_if(kept).alias("orders"),
        F.coalesce(F.sum(F.when(kept, F.col("amount"))), F.lit(0)).cast("decimal(14,2)").alias("revenue"))
    now = dim.filter(F.col(current)).select("customer_id", "name", "city", "segment")
    return (now.join(stats, "customer_id", "left")
            .fillna({"orders": 0})
            .withColumn("revenue", F.coalesce("revenue", F.lit(0).cast("decimal(14,2)")))
            .orderBy(F.desc("revenue"), "customer_id"))


def compare_tables(a: DataFrame, b: DataFrame) -> tuple[int, int]:
    """(rows only in a, rows only in b), comparing whole rows with duplicates counted. (0, 0) = identical."""
    if set(a.columns) != set(b.columns):
        raise ValueError(f"Columns differ: {sorted(set(a.columns) ^ set(b.columns))}")
    cols = sorted(a.columns)
    a, b = a.select(cols), b.select(cols)
    return a.exceptAll(b).count(), b.exceptAll(a).count()
