import pytest
from pathlib import Path
from health_sync.config import load_config


def test_load_config_returns_correct_values(tmp_path):
    config_file = tmp_path / "config.toml"
    config_file.write_text(
        '[iphone]\nhost = "192.168.1.42"\nport = 9000\n\n'
        '[aws]\nregion = "eu-central-1"\nbucket = "my-bucket"\n'
    )
    cfg = load_config(config_file)
    assert cfg.iphone.host == "192.168.1.42"
    assert cfg.iphone.port == 9000
    assert cfg.aws.region == "eu-central-1"
    assert cfg.aws.bucket == "my-bucket"


def test_load_config_uses_default_port(tmp_path):
    config_file = tmp_path / "config.toml"
    config_file.write_text(
        '[iphone]\nhost = "10.0.0.1"\n\n[aws]\nregion = "us-east-1"\nbucket = "bucket"\n'
    )
    cfg = load_config(config_file)
    assert cfg.iphone.port == 9000


def test_load_config_profile_is_optional(tmp_path):
    config_file = tmp_path / "config.toml"
    config_file.write_text(
        '[iphone]\nhost = "10.0.0.1"\n\n[aws]\nregion = "eu-central-1"\nbucket = "b"\n'
    )
    cfg = load_config(config_file)
    assert cfg.aws.profile is None


def test_load_config_reads_profile(tmp_path):
    config_file = tmp_path / "config.toml"
    config_file.write_text(
        '[iphone]\nhost = "10.0.0.1"\n\n'
        '[aws]\nregion = "eu-central-1"\nbucket = "b"\nprofile = "health-sync"\n'
    )
    cfg = load_config(config_file)
    assert cfg.aws.profile == "health-sync"
