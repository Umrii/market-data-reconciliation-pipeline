"""Raw-zone writer: idempotent, atomic landing of unmodified vendor payloads.

Layout (FR-01-2):  raw/{source}/{instrument}/{date}/{run_ts}.json
`run_ts` is the *logical* run timestamp, so re-running the same window writes to
the same path and overwrites — no duplicates (FR-01-3 / AT-S1-2).
"""
from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Any

from core.timeutils import to_utc


def raw_path(raw_dir: str | Path, source_id: str, instrument: str, run_ts: datetime) -> Path:
    """Deterministic path for one (source, instrument, run_ts) raw payload."""
    run_ts = to_utc(run_ts)
    date_part = run_ts.strftime("%Y-%m-%d")
    file_part = run_ts.strftime("%Y%m%dT%H%M%SZ") + ".json"
    return Path(raw_dir) / source_id / instrument / date_part / file_part


def write_raw(
    raw_dir: str | Path,
    source_id: str,
    instrument: str,
    run_ts: datetime,
    payload: Any,
) -> Path:
    """Write `payload` as JSON to the deterministic raw path, overwriting atomically."""
    path = raw_path(raw_dir, source_id, instrument, run_ts)
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, indent=2, ensure_ascii=False)

    # Write to a temp file in the same directory, then atomically replace the
    # target. os.replace overwrites any existing file and never leaves a
    # half-written file behind, even if the process dies mid-write.
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=".tmp-", suffix=".json")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(tmp_name, path)
    except BaseException:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return path
