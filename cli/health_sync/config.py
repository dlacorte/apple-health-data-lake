from __future__ import annotations
import tomllib
from dataclasses import dataclass
from pathlib import Path

DEFAULT_CONFIG_PATH = Path.home() / ".config" / "health-sync" / "config.toml"


@dataclass
class IPhoneConfig:
    host: str
    port: int = 9000


@dataclass
class AWSConfig:
    region: str
    bucket: str
    profile: str | None = None


@dataclass
class Config:
    iphone: IPhoneConfig
    aws: AWSConfig


def load_config(path: Path = DEFAULT_CONFIG_PATH) -> Config:
    with open(path, "rb") as f:
        data = tomllib.load(f)
    return Config(
        iphone=IPhoneConfig(
            host=data["iphone"]["host"],
            port=data["iphone"].get("port", 9000),
        ),
        aws=AWSConfig(
            region=data["aws"]["region"],
            bucket=data["aws"]["bucket"],
            profile=data["aws"].get("profile"),
        ),
    )
