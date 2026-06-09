"""Shared fixtures. No test makes a live network or filesystem-of-record call:
HTTP is mocked with respx and secrets are dummies (the real dev.env is never read).
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from core.config import AppConfig, Secrets, SourceSettings, StorageSettings

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def load_fixture():
    def _load(name: str):
        return json.loads((FIXTURES / name).read_text(encoding="utf-8"))

    return _load


@pytest.fixture
def run_ts() -> datetime:
    return datetime(2025, 1, 15, 10, 5, tzinfo=timezone.utc)


def _source(base_url: str, api_key_env: str | None = None) -> SourceSettings:
    # backoff_base_seconds=0 -> retries are instant, keeping the suite fast.
    return SourceSettings(
        base_url=base_url,
        timeout_seconds=5,
        max_retries=3,
        backoff_base_seconds=0,
        api_key_env=api_key_env,
    )


@pytest.fixture
def yahoo_settings() -> SourceSettings:
    return _source("https://query1.finance.yahoo.com/v8/finance/chart")


@pytest.fixture
def av_settings() -> SourceSettings:
    return _source("https://www.alphavantage.co/query", api_key_env="alpha_vantage_key")


@pytest.fixture
def td_settings() -> SourceSettings:
    return _source("https://api.twelvedata.com/time_series", api_key_env="twelve_data_key")


@pytest.fixture
def dummy_secrets() -> Secrets:
    return Secrets(alpha_vantage_key="DUMMY_AV", twelve_data_key="DUMMY_TD", _env_file=None)


@pytest.fixture
def runner_config(tmp_path) -> AppConfig:
    return AppConfig(
        instruments=["BARC.L", "HSBA.L"],
        sources={
            "yahoo": _source("https://query1.finance.yahoo.com/v8/finance/chart"),
            "alphavantage": _source("https://www.alphavantage.co/query", "alpha_vantage_key"),
            "twelvedata": _source("https://api.twelvedata.com/time_series", "twelve_data_key"),
        },
        storage=StorageSettings(raw_dir=str(tmp_path)),
    )
