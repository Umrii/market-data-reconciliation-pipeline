from pathlib import Path

import httpx
import respx

from core.config import Secrets
from ingestion.run import main, run_ingestion


@respx.mock
def test_runner_isolates_rate_limited_source(runner_config, dummy_secrets, run_ts, load_fixture):
    # AT-S1-3: an Alpha Vantage 429 must not block Yahoo / Twelve Data.
    respx.get(host="query1.finance.yahoo.com").mock(
        return_value=httpx.Response(200, json=load_fixture("yahoo_chart.json"))
    )
    respx.get(host="www.alphavantage.co").mock(return_value=httpx.Response(429))
    respx.get(host="api.twelvedata.com").mock(
        return_value=httpx.Response(200, json=load_fixture("twelvedata_series.json"))
    )

    outcomes = run_ingestion(runner_config, dummy_secrets, run_ts=run_ts)

    raw = Path(runner_config.storage.raw_dir)
    for inst in runner_config.instruments:
        assert (raw / "yahoo" / inst / "2025-01-15" / "20250115T100500Z.json").exists()
        assert (raw / "twelvedata" / inst / "2025-01-15" / "20250115T100500Z.json").exists()
        assert not (raw / "alphavantage" / inst).exists()

    status = {(o.source, o.instrument): o.status for o in outcomes}
    for inst in runner_config.instruments:
        assert status[("yahoo", inst)] == "ok"
        assert status[("twelvedata", inst)] == "ok"
        assert status[("alphavantage", inst)] == "error"


@respx.mock
def test_runner_lands_files_for_every_source(runner_config, dummy_secrets, run_ts, load_fixture):
    # AT-S1-1 (shape): every source x instrument lands a file under the right path.
    respx.get(host="query1.finance.yahoo.com").mock(
        return_value=httpx.Response(200, json=load_fixture("yahoo_chart.json"))
    )
    respx.get(host="www.alphavantage.co").mock(
        return_value=httpx.Response(200, json=load_fixture("alphavantage_intraday.json"))
    )
    respx.get(host="api.twelvedata.com").mock(
        return_value=httpx.Response(200, json=load_fixture("twelvedata_series.json"))
    )

    outcomes = run_ingestion(runner_config, dummy_secrets, run_ts=run_ts)

    assert len(outcomes) == 3 * len(runner_config.instruments)
    assert all(o.status == "ok" for o in outcomes)

    raw = Path(runner_config.storage.raw_dir)
    for source in ("yahoo", "alphavantage", "twelvedata"):
        for inst in runner_config.instruments:
            assert (raw / source / inst / "2025-01-15" / "20250115T100500Z.json").exists()


@respx.mock
def test_main_cli_lands_file_and_exits_zero(tmp_path, monkeypatch, load_fixture):
    # AT-S1-1 via the actual entrypoint: `python -m ingestion` -> main().
    respx.get(host="query1.finance.yahoo.com").mock(
        return_value=httpx.Response(200, json=load_fixture("yahoo_chart.json"))
    )
    respx.get(host="www.alphavantage.co").mock(
        return_value=httpx.Response(200, json=load_fixture("alphavantage_intraday.json"))
    )
    respx.get(host="api.twelvedata.com").mock(
        return_value=httpx.Response(200, json=load_fixture("twelvedata_series.json"))
    )

    raw_dir = (tmp_path / "raw").as_posix()
    cfg = tmp_path / "config.yaml"
    cfg.write_text(
        f"""
instruments:
  - BARC.L
storage:
  raw_dir: '{raw_dir}'
sources:
  yahoo:
    base_url: 'https://query1.finance.yahoo.com/v8/finance/chart'
    backoff_base_seconds: 0
  alphavantage:
    base_url: 'https://www.alphavantage.co/query'
    backoff_base_seconds: 0
    api_key_env: 'alpha_vantage_key'
  twelvedata:
    base_url: 'https://api.twelvedata.com/time_series'
    backoff_base_seconds: 0
    api_key_env: 'twelve_data_key'
""",
        encoding="utf-8",
    )

    # Never read the real dev.env from a test.
    monkeypatch.setattr(
        "ingestion.run.load_secrets",
        lambda: Secrets(alpha_vantage_key="x", twelve_data_key="y", _env_file=None),
    )

    rc = main(
        ["--config", str(cfg), "--run-ts", "2025-01-15T10:05:00+00:00", "--instruments", "BARC.L"]
    )

    assert rc == 0
    assert (Path(raw_dir) / "yahoo" / "BARC.L" / "2025-01-15" / "20250115T100500Z.json").exists()
    assert (Path(raw_dir) / "alphavantage" / "BARC.L" / "2025-01-15" / "20250115T100500Z.json").exists()
    assert (Path(raw_dir) / "twelvedata" / "BARC.L" / "2025-01-15" / "20250115T100500Z.json").exists()
