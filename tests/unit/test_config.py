from pathlib import Path

from core.config import Secrets, SourceSettings, load_config, resolve_api_key

CONFIG_PATH = Path(__file__).resolve().parents[2] / "config.yaml"


def test_config_yaml_loads_expected_universe():
    cfg = load_config(CONFIG_PATH)
    assert len(cfg.instruments) == 10
    assert "LSEG.L" in cfg.instruments
    assert "VOD.L" not in cfg.instruments
    assert set(cfg.sources) == {"yahoo", "alphavantage", "twelvedata"}
    assert cfg.sources["alphavantage"].api_key_env == "alpha_vantage_key"
    assert cfg.sources["twelvedata"].api_key_env == "twelve_data_key"
    assert cfg.sources["yahoo"].api_key_env is None


def test_quality_thresholds_present():
    cfg = load_config(CONFIG_PATH)
    assert cfg.quality.discrepancy_pct_threshold == 0.5
    assert cfg.quality.gap_completeness_threshold == 95.0
    assert cfg.quality.staleness_consecutive_bars == 5
    assert cfg.quality.alert_score_threshold == 80.0


def test_secrets_read_from_env(monkeypatch):
    monkeypatch.setenv("alpha_vantage_key", "AAA")
    monkeypatch.setenv("twelve_data_key", "BBB")
    secrets = Secrets(_env_file=None)
    assert secrets.alpha_vantage_key == "AAA"
    assert secrets.twelve_data_key == "BBB"


def test_resolve_api_key_uses_declared_env_name(monkeypatch):
    monkeypatch.delenv("alpha_vantage_key", raising=False)
    secrets = Secrets(alpha_vantage_key="ZZZ", _env_file=None)
    keyed = SourceSettings(base_url="x", api_key_env="alpha_vantage_key")
    keyless = SourceSettings(base_url="x", api_key_env=None)
    assert resolve_api_key(keyed, secrets) == "ZZZ"
    assert resolve_api_key(keyless, secrets) is None
