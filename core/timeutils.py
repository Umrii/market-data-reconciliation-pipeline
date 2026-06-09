"""UTC time helpers shared by ingestion and the raw writer.

Every timestamp in the pipeline is handled in UTC. `run_ts` is a *logical* run
timestamp (the scheduled data interval), not wall-clock execution time — this is
what makes re-runs idempotent (see ingestion.raw_writer).
"""
from __future__ import annotations

from datetime import datetime, timezone


def now_utc() -> datetime:
    """Current time as a timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


def to_utc(dt: datetime) -> datetime:
    """Return `dt` as timezone-aware UTC. Naive datetimes are assumed to be UTC."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def floor_run_ts(dt: datetime, granularity_minutes: int) -> datetime:
    """Floor `dt` (UTC) down to the schedule granularity.

    Two manual runs seconds apart fall in the same window -> identical run_ts ->
    the raw writer overwrites rather than duplicating (FR-01-3 / AT-S1-2).
    """
    dt = to_utc(dt)
    if granularity_minutes <= 0:
        return dt.replace(second=0, microsecond=0)
    discard = dt.minute % granularity_minutes
    return dt.replace(minute=dt.minute - discard, second=0, microsecond=0)
