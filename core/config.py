"""Typed configuration: `config.yaml` (tunables) + environment secrets (API keys).

Per NFR-05, all thresholds and source settings come from config.yaml so behaviour
changes need no code edits. Secrets never live in config.yaml — they are read from
environment variables / dev.env via pydantic-settings.
"""
from __future__ import annotations

import os
from pathlib import Path

import yaml
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_CONFIG_PATH = "config.yaml"


class IngestionSettings(BaseModel):
    interval: str = "1min"
    lookback_minutes: int = 120
    schedule_granularity_minutes: int = 5


class StorageSettings(BaseModel):
    raw_dir: str = "raw"


class SourceSettings(BaseModel):
    enabled: bool = True
    base_url: str
    timeout_seconds: float = 30.0
    max_retries: int = 3  # total HTTP attempts per fetch (initial + retries)
    backoff_base_seconds: float = 1.0
    requests_per_minute: int | None = None
    api_key_env: str | None = None


class QualityPenalties(BaseModel):
    discrepancy: float = 2.0
    gap: float = 1.0
    staleness: float = 3.0


class QualitySettings(BaseModel):
    discrepancy_pct_threshold: float = 0.5
    gap_completeness_threshold: float = 95.0
    staleness_consecutive_bars: int = 5
    alert_score_threshold: float = 80.0
    penalties: QualityPenalties = Field(default_factory=QualityPenalties)


class AppConfig(BaseModel):
    instruments: list[str]
    sources: dict[str, SourceSettings]
    ingestion: IngestionSettings = Field(default_factory=IngestionSettings)
    storage: StorageSettings = Field(default_factory=StorageSettings)
    quality: QualitySettings = Field(default_factory=QualitySettings)


class Secrets(BaseSettings):
    """API keys, read from environment variables or dev.env (env vars win)."""

    model_config = SettingsConfigDict(
        env_file="dev.env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    alpha_vantage_key: str | None = None
    twelve_data_key: str | None = None


def load_config(path: str | Path = DEFAULT_CONFIG_PATH) -> AppConfig:
    """Load and validate config.yaml into a typed AppConfig."""
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    return AppConfig.model_validate(data)


def load_secrets() -> Secrets:
    """Load API keys from the environment / dev.env."""
    return Secrets()


def resolve_api_key(source: SourceSettings, secrets: Secrets) -> str | None:
    """Resolve a source's API key by the env-var name it declares (api_key_env)."""
    if not source.api_key_env:
        return None
    return os.environ.get(source.api_key_env) or getattr(secrets, source.api_key_env, None)
