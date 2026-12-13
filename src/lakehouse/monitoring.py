"""Operational checks: which batch a triggered run processed, and whether data is still arriving."""
from __future__ import annotations

from datetime import datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def latest_batch(bronze: DataFrame) -> int:
    """The newest batch number among the bronze rows' source files (batch_NNNN.json).
    A file-arrival-triggered run has no batch parameter, so the gold step finds it this way."""
    n = bronze.select(F.max(F.regexp_extract("_source_file", r"batch_(\d+)\.", 1).cast("int"))).first()[0]
    if n is None:
        raise ValueError("No batch files found in bronze")
    return n


def freshness_failures(last_arrival: datetime | None, now: datetime, max_hours: float) -> list[str]:
    """Reasons to alert. Empty = fresh. A file-arrival trigger can't notice files that never come,
    so this runs on a schedule."""
    if last_arrival is None:
        return ["no files have ever arrived"]
    age = now - last_arrival
    if age > timedelta(hours=max_hours):
        return [f"newest file is {age.total_seconds() / 3600:.1f} h old (limit {max_hours:g} h)"]
    return []
