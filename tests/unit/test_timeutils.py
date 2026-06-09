from datetime import datetime, timedelta, timezone

from core.timeutils import floor_run_ts, now_utc, to_utc


def test_to_utc_assumes_naive_is_utc():
    naive = datetime(2025, 1, 15, 10, 5)
    assert to_utc(naive) == datetime(2025, 1, 15, 10, 5, tzinfo=timezone.utc)


def test_to_utc_converts_aware_offset():
    plus2 = timezone(timedelta(hours=2))
    dt = datetime(2025, 1, 15, 12, 5, tzinfo=plus2)
    assert to_utc(dt) == datetime(2025, 1, 15, 10, 5, tzinfo=timezone.utc)


def test_floor_run_ts_rounds_down_to_granularity():
    dt = datetime(2025, 1, 15, 10, 7, 33, 500, tzinfo=timezone.utc)
    assert floor_run_ts(dt, 5) == datetime(2025, 1, 15, 10, 5, tzinfo=timezone.utc)


def test_floor_run_ts_on_exact_boundary_is_unchanged():
    dt = datetime(2025, 1, 15, 10, 10, tzinfo=timezone.utc)
    assert floor_run_ts(dt, 5) == datetime(2025, 1, 15, 10, 10, tzinfo=timezone.utc)


def test_now_utc_is_timezone_aware():
    assert now_utc().tzinfo is timezone.utc
