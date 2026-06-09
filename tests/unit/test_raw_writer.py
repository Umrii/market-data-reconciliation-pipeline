import json
from datetime import datetime, timezone

from ingestion.raw_writer import raw_path, write_raw


def test_raw_path_structure(run_ts, tmp_path):
    path = raw_path(tmp_path, "yahoo", "BARC.L", run_ts)
    assert path == tmp_path / "yahoo" / "BARC.L" / "2025-01-15" / "20250115T100500Z.json"


def test_write_creates_file_with_payload(run_ts, tmp_path):
    path = write_raw(tmp_path, "twelvedata", "BARC.L", run_ts, {"a": 1})
    assert path.exists()
    assert json.loads(path.read_text(encoding="utf-8")) == {"a": 1}


def test_write_is_idempotent_overwrite(run_ts, tmp_path):
    # AT-S1-2: re-running the same window overwrites; no duplicate files.
    first = write_raw(tmp_path, "yahoo", "BARC.L", run_ts, {"v": 1})
    second = write_raw(tmp_path, "yahoo", "BARC.L", run_ts, {"v": 2})
    assert first == second
    siblings = list(first.parent.iterdir())
    assert siblings == [first]  # exactly one file, no temp leftovers
    assert json.loads(first.read_text(encoding="utf-8")) == {"v": 2}


def test_distinct_run_ts_yield_distinct_files(tmp_path):
    a = datetime(2025, 1, 15, 10, 5, tzinfo=timezone.utc)
    b = datetime(2025, 1, 15, 10, 10, tzinfo=timezone.utc)
    pa = write_raw(tmp_path, "yahoo", "BARC.L", a, {"v": "a"})
    pb = write_raw(tmp_path, "yahoo", "BARC.L", b, {"v": "b"})
    assert pa != pb
    assert pa.exists() and pb.exists()
