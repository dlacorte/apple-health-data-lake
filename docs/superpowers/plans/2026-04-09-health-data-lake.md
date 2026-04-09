# Apple Health Data Lake Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a CLI tool and AWS serverless pipeline that pulls Apple Health data from an iPhone via TCP, stores it in a three-layer S3 medallion architecture (Bronze/Silver/Gold), and makes it queryable via Amazon Athena SQL.

**Architecture:** The `health-sync` CLI connects to the Health Auto Export TCP server on the iPhone (JSON-RPC 2.0 over port 9000) and uploads raw JSON to S3 Bronze. An S3 `ObjectCreated` event triggers Lambda 1, which normalizes JSON to Parquet in Silver. A daily EventBridge rule triggers Lambda 2, which aggregates Silver into Gold daily summaries. AWS Glue registers schemas so Athena can query all three layers. Infrastructure is provisioned with AWS CDK (Python).

**Tech Stack:** Python 3.12, click, boto3, pyarrow, pandas, aws-cdk-lib, aws-cdk.aws-lambda-python-alpha, pytest, moto[s3] >= 5.0

---

## File Map

```
health-app/
├── pyproject.toml                      # CLI package + dev deps
├── conftest.py                         # sys.path config for tests
├── .env.example                        # Template for local config
├── cli/
│   └── health_sync/
│       ├── __init__.py                 # empty
│       ├── config.py                   # Load TOML config
│       ├── tcp_client.py               # JSON-RPC over TCP socket
│       ├── s3_uploader.py              # Upload Bronze JSON to S3
│       └── cli.py                      # click commands
├── lambdas/
│   ├── layer/
│   │   └── requirements.txt            # pyarrow>=15.0, pandas>=2.2
│   ├── bronze_to_silver/
│   │   └── handler.py                  # S3-triggered: JSON → Parquet
│   └── silver_to_gold/
│       └── handler.py                  # Scheduled: aggregate Silver → Gold
├── cdk/
│   ├── requirements.txt                # aws-cdk-lib, constructs, alpha modules
│   ├── app.py                          # CDK entry point
│   └── stacks/
│       └── health_lake_stack.py        # All AWS resources in one stack
└── tests/
    ├── test_config.py
    ├── test_tcp_client.py
    ├── test_s3_uploader.py
    ├── test_cli.py
    ├── test_bronze_to_silver.py
    └── test_silver_to_gold.py
```

---

## Task 1: Project Scaffolding

**Files:**
- Create: `pyproject.toml`
- Create: `conftest.py`
- Create: `.env.example`
- Create: `cli/health_sync/__init__.py`
- Create: `lambdas/layer/requirements.txt`
- Create: `cdk/requirements.txt`

- [ ] **Step 1: Create pyproject.toml**

```toml
[project]
name = "health-sync"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = [
    "click>=8.1",
    "boto3>=1.34",
    "pyarrow>=15.0",
    "pandas>=2.2",
]

[project.optional-dependencies]
dev = [
    "pytest>=8.0",
    "moto[s3]>=5.0",
    "pytest-cov>=5.0",
]

[project.scripts]
health-sync = "health_sync.cli:main"

[build-system]
requires = ["setuptools>=68"]
build-backend = "setuptools.backends.legacy:build"

[tool.pytest.ini_options]
testpaths = ["tests"]
```

- [ ] **Step 2: Create conftest.py at repo root**

```python
import sys
from pathlib import Path

# Make cli/ and lambdas/ importable in tests
sys.path.insert(0, str(Path(__file__).parent / "cli"))
sys.path.insert(0, str(Path(__file__).parent / "lambdas"))
```

- [ ] **Step 3: Create lambdas/layer/requirements.txt**

```
pyarrow>=15.0
pandas>=2.2
```

- [ ] **Step 4: Create cdk/requirements.txt**

```
aws-cdk-lib>=2.140.0
constructs>=10.3.0
aws-cdk.aws-lambda-python-alpha>=2.140.0a0
```

- [ ] **Step 5: Create .env.example**

```toml
# Copy to ~/.config/health-sync/config.toml and fill in your values

[iphone]
host = "192.168.1.X"   # Your iPhone's local IP (Settings > Wi-Fi > tap network)
port = 9000

[aws]
region = "eu-central-1"
bucket = "health-data-lake-YOUR_ACCOUNT_ID"
```

- [ ] **Step 6: Create empty cli/health_sync/__init__.py**

```python
```

- [ ] **Step 7: Install dev dependencies**

```bash
pip install -e ".[dev]"
```

Expected: No errors. `health-sync --help` should fail with "No such command" (CLI not yet implemented).

- [ ] **Step 8: Commit**

```bash
git init
git add pyproject.toml conftest.py .env.example cli/ lambdas/layer/ cdk/requirements.txt
git commit -m "feat: project scaffolding"
```

---

## Task 2: Config Module

**Files:**
- Create: `cli/health_sync/config.py`
- Create: `tests/test_config.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/test_config.py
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
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/test_config.py -v
```

Expected: `FAILED` — `ModuleNotFoundError: No module named 'health_sync.config'`

- [ ] **Step 3: Implement cli/health_sync/config.py**

```python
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
        ),
    )
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
pytest tests/test_config.py -v
```

Expected: `2 passed`

- [ ] **Step 5: Commit**

```bash
git add cli/health_sync/config.py tests/test_config.py
git commit -m "feat: config module with TOML loading"
```

---

## Task 3: TCP Client

**Files:**
- Create: `cli/health_sync/tcp_client.py`
- Create: `tests/test_tcp_client.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/test_tcp_client.py
import json
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock

from health_sync.tcp_client import pull_health_metrics, pull_workouts


MOCK_RESPONSE = {
    "jsonrpc": "2.0",
    "id": "test-id",
    "result": {
        "content": [{"type": "text", "text": "{}"}]
    },
}


def _make_mock_socket(response: dict):
    """Return a mock socket that yields response bytes then EOF."""
    mock_sock = MagicMock()
    encoded = json.dumps(response).encode("utf-8")
    mock_sock.recv.side_effect = [encoded, b""]
    return mock_sock


def test_pull_health_metrics_sends_correct_rpc():
    mock_sock = _make_mock_socket(MOCK_RESPONSE)

    with patch("socket.socket") as mock_socket_class:
        mock_socket_class.return_value.__enter__.return_value = mock_sock

        start = datetime(2026, 4, 8, tzinfo=timezone.utc)
        end = datetime(2026, 4, 9, tzinfo=timezone.utc)
        result = pull_health_metrics("192.168.1.1", 9000, start, end, ["heart_rate"])

    assert result == MOCK_RESPONSE
    mock_sock.connect.assert_called_once_with(("192.168.1.1", 9000))
    sent_bytes = mock_sock.sendall.call_args[0][0]
    payload = json.loads(sent_bytes)
    assert payload["method"] == "callTool"
    assert payload["params"]["name"] == "health_metrics"
    assert "heart_rate" in payload["params"]["arguments"]["metrics"]
    assert payload["params"]["arguments"]["start"] == "2026-04-08 00:00:00 +0000"


def test_pull_health_metrics_raises_on_rpc_error():
    error_response = {"jsonrpc": "2.0", "id": "x", "error": {"code": -1, "message": "fail"}}
    mock_sock = _make_mock_socket(error_response)

    with patch("socket.socket") as mock_socket_class:
        mock_socket_class.return_value.__enter__.return_value = mock_sock
        import pytest
        with pytest.raises(RuntimeError, match="TCP server error"):
            pull_health_metrics("192.168.1.1", 9000,
                                datetime(2026, 4, 8, tzinfo=timezone.utc),
                                datetime(2026, 4, 9, tzinfo=timezone.utc),
                                ["heart_rate"])


def test_pull_workouts_sends_correct_tool_name():
    mock_sock = _make_mock_socket(MOCK_RESPONSE)

    with patch("socket.socket") as mock_socket_class:
        mock_socket_class.return_value.__enter__.return_value = mock_sock
        pull_workouts("192.168.1.1", 9000,
                      datetime(2026, 4, 8, tzinfo=timezone.utc),
                      datetime(2026, 4, 9, tzinfo=timezone.utc))

    sent_bytes = mock_sock.sendall.call_args[0][0]
    payload = json.loads(sent_bytes)
    assert payload["params"]["name"] == "workouts"
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_tcp_client.py -v
```

Expected: `FAILED` — `ModuleNotFoundError: No module named 'health_sync.tcp_client'`

- [ ] **Step 3: Implement cli/health_sync/tcp_client.py**

```python
from __future__ import annotations
import json
import socket
import uuid
from datetime import datetime

BUFFER_SIZE = 65536  # 64 KB read buffer


def _send_rpc(host: str, port: int, payload: dict) -> dict:
    """Open a TCP connection, send one JSON-RPC request, read full response."""
    raw = json.dumps(payload).encode("utf-8")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(30)
        sock.connect((host, port))
        sock.sendall(raw)
        sock.shutdown(socket.SHUT_WR)  # signal end-of-write to server

        chunks: list[bytes] = []
        while True:
            chunk = sock.recv(BUFFER_SIZE)
            if not chunk:
                break
            chunks.append(chunk)

    response = json.loads(b"".join(chunks).decode("utf-8"))
    if "error" in response:
        raise RuntimeError(f"TCP server error: {response['error']}")
    return response


def pull_health_metrics(
    host: str,
    port: int,
    start: datetime,
    end: datetime,
    metrics: list[str],
) -> dict:
    """Pull health metrics for a date range from the iPhone TCP server."""
    payload = {
        "jsonrpc": "2.0",
        "id": str(uuid.uuid4()),
        "method": "callTool",
        "params": {
            "name": "health_metrics",
            "arguments": {
                "start": start.strftime("%Y-%m-%d %H:%M:%S +0000"),
                "end": end.strftime("%Y-%m-%d %H:%M:%S +0000"),
                "metrics": metrics,
            },
        },
    }
    return _send_rpc(host, port, payload)


def pull_workouts(
    host: str,
    port: int,
    start: datetime,
    end: datetime,
) -> dict:
    """Pull workout data for a date range from the iPhone TCP server."""
    payload = {
        "jsonrpc": "2.0",
        "id": str(uuid.uuid4()),
        "method": "callTool",
        "params": {
            "name": "workouts",
            "arguments": {
                "start": start.strftime("%Y-%m-%d %H:%M:%S +0000"),
                "end": end.strftime("%Y-%m-%d %H:%M:%S +0000"),
            },
        },
    }
    return _send_rpc(host, port, payload)
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
pytest tests/test_tcp_client.py -v
```

Expected: `3 passed`

- [ ] **Step 5: Manual smoke test against real iPhone**

Ensure the Health Auto Export app is open on your iPhone and both devices are on the same Wi-Fi. Then run this one-off script to see the actual response format (do not commit this file):

```python
# scratch_tcp.py  (delete after use)
import json, socket
from datetime import datetime, timezone

HOST = "192.168.1.X"   # replace with your iPhone IP
PORT = 9000

payload = {
    "jsonrpc": "2.0", "id": "smoke-test", "method": "callTool",
    "params": {
        "name": "health_metrics",
        "arguments": {
            "start": "2026-04-08 00:00:00 +0000",
            "end":   "2026-04-09 00:00:00 +0000",
            "metrics": ["heart_rate"],
        },
    },
}

with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
    s.settimeout(30)
    s.connect((HOST, PORT))
    s.sendall(json.dumps(payload).encode())
    s.shutdown(socket.SHUT_WR)
    data = b""
    while chunk := s.recv(65536):
        data += chunk

response = json.loads(data)
print(json.dumps(response, indent=2))
```

```bash
python scratch_tcp.py
```

**Important:** Note the exact structure of `response["result"]["content"][0]["text"]`. If it differs from the structure assumed in Task 6, adjust `bronze_to_silver/handler.py` accordingly. Expected structure:

```json
{
  "data": {
    "metrics": [
      {
        "name": "heart_rate",
        "units": "count/min",
        "data": [
          {"date": "2026-04-08 08:32:00 +0000", "qty": 62.0, "source": "Apple Watch"}
        ]
      }
    ]
  }
}
```

- [ ] **Step 6: Commit**

```bash
git add cli/health_sync/tcp_client.py tests/test_tcp_client.py
git commit -m "feat: TCP client for iPhone JSON-RPC connection"
```

---

## Task 4: S3 Uploader

**Files:**
- Create: `cli/health_sync/s3_uploader.py`
- Create: `tests/test_s3_uploader.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/test_s3_uploader.py
import json
from datetime import datetime, timezone

import boto3
import pytest
from moto import mock_aws

from health_sync.s3_uploader import upload_bronze


@pytest.fixture()
def s3_bucket():
    with mock_aws():
        boto3.client("s3", region_name="eu-central-1").create_bucket(
            Bucket="test-bucket",
            CreateBucketConfiguration={"LocationConstraint": "eu-central-1"},
        )
        yield "test-bucket"


def test_upload_bronze_writes_envelope_to_s3(s3_bucket):
    start = datetime(2026, 4, 8, tzinfo=timezone.utc)
    end = datetime(2026, 4, 9, tzinfo=timezone.utc)
    rpc_response = {"result": {"content": [{"type": "text", "text": "{}"}]}}

    with mock_aws():
        boto3.client("s3", region_name="eu-central-1").create_bucket(
            Bucket=s3_bucket,
            CreateBucketConfiguration={"LocationConstraint": "eu-central-1"},
        ) if False else None  # bucket already created by fixture

        key = upload_bronze(s3_bucket, "eu-central-1", start, end, "metrics", rpc_response)

    assert key.startswith("bronze/metrics/")
    assert key.endswith(".json")


def test_upload_bronze_envelope_contains_metadata(s3_bucket):
    start = datetime(2026, 4, 8, tzinfo=timezone.utc)
    end = datetime(2026, 4, 9, tzinfo=timezone.utc)
    rpc_response = {"result": {"content": []}}

    with mock_aws():
        boto3.client("s3", region_name="eu-central-1").create_bucket(
            Bucket=s3_bucket,
            CreateBucketConfiguration={"LocationConstraint": "eu-central-1"},
        ) if False else None

        key = upload_bronze(s3_bucket, "eu-central-1", start, end, "metrics", rpc_response)
        obj = boto3.client("s3", region_name="eu-central-1").get_object(
            Bucket=s3_bucket, Key=key
        )
        envelope = json.loads(obj["Body"].read())

    assert envelope["source"] == "tcp"
    assert envelope["date_from"] == "2026-04-08"
    assert envelope["date_to"] == "2026-04-09"
    assert envelope["data"] == rpc_response
    assert "pulled_at" in envelope
```

> **Note on moto fixture:** The `mock_aws` context manager must wrap both the bucket creation and the function under test. Rewrite the tests using a single `mock_aws` block:

```python
# tests/test_s3_uploader.py  (corrected, replace the file above with this)
import json
from datetime import datetime, timezone

import boto3
import pytest
from moto import mock_aws

from health_sync.s3_uploader import upload_bronze

REGION = "eu-central-1"
BUCKET = "test-bucket"


@pytest.fixture()
def aws_setup():
    with mock_aws():
        boto3.client("s3", region_name=REGION).create_bucket(
            Bucket=BUCKET,
            CreateBucketConfiguration={"LocationConstraint": REGION},
        )
        yield


def test_upload_bronze_returns_bronze_key(aws_setup):
    start = datetime(2026, 4, 8, tzinfo=timezone.utc)
    end = datetime(2026, 4, 9, tzinfo=timezone.utc)
    key = upload_bronze(BUCKET, REGION, start, end, "metrics", {"result": {}})
    assert key.startswith("bronze/metrics/")
    assert key.endswith(".json")


def test_upload_bronze_envelope_has_correct_metadata(aws_setup):
    start = datetime(2026, 4, 8, tzinfo=timezone.utc)
    end = datetime(2026, 4, 9, tzinfo=timezone.utc)
    rpc = {"result": {"content": []}}
    key = upload_bronze(BUCKET, REGION, start, end, "metrics", rpc)

    obj = boto3.client("s3", region_name=REGION).get_object(Bucket=BUCKET, Key=key)
    envelope = json.loads(obj["Body"].read())

    assert envelope["source"] == "tcp"
    assert envelope["date_from"] == "2026-04-08"
    assert envelope["date_to"] == "2026-04-09"
    assert envelope["data"] == rpc
    assert "pulled_at" in envelope
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_s3_uploader.py -v
```

Expected: `FAILED` — `ModuleNotFoundError: No module named 'health_sync.s3_uploader'`

- [ ] **Step 3: Implement cli/health_sync/s3_uploader.py**

```python
from __future__ import annotations
import json
from datetime import datetime, timezone

import boto3


def upload_bronze(
    bucket: str,
    region: str,
    date_from: datetime,
    date_to: datetime,
    data_type: str,
    rpc_response: dict,
) -> str:
    """Wrap RPC response in a metadata envelope and upload to S3 Bronze prefix."""
    pulled_at = datetime.now(timezone.utc)

    envelope = {
        "pulled_at": pulled_at.isoformat(),
        "source": "tcp",
        "date_from": date_from.strftime("%Y-%m-%d"),
        "date_to": date_to.strftime("%Y-%m-%d"),
        "data": rpc_response,
    }

    key = (
        f"bronze/{data_type}/"
        f"year={pulled_at.year:04d}/"
        f"month={pulled_at.month:02d}/"
        f"day={pulled_at.day:02d}/"
        f"pull_{pulled_at.strftime('%Y%m%dT%H%M%SZ')}.json"
    )

    boto3.client("s3", region_name=region).put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(envelope, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )

    return key
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
pytest tests/test_s3_uploader.py -v
```

Expected: `2 passed`

- [ ] **Step 5: Commit**

```bash
git add cli/health_sync/s3_uploader.py tests/test_s3_uploader.py
git commit -m "feat: S3 uploader with Bronze metadata envelope"
```

---

## Task 5: CLI Pull Command

**Files:**
- Create: `cli/health_sync/cli.py`
- Create: `tests/test_cli.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/test_cli.py
from unittest.mock import patch, MagicMock
from click.testing import CliRunner
from health_sync.cli import main
from health_sync.config import Config, IPhoneConfig, AWSConfig


MOCK_CONFIG = Config(
    iphone=IPhoneConfig(host="192.168.1.42", port=9000),
    aws=AWSConfig(region="eu-central-1", bucket="my-bucket"),
)
MOCK_RPC = {"result": {"content": []}}


def test_pull_with_days_calls_tcp_and_uploads():
    with patch("health_sync.cli.load_config", return_value=MOCK_CONFIG), \
         patch("health_sync.cli.pull_health_metrics", return_value=MOCK_RPC) as mock_metrics, \
         patch("health_sync.cli.pull_workouts", return_value=MOCK_RPC) as mock_workouts, \
         patch("health_sync.cli.upload_bronze", return_value="bronze/metrics/.../file.json") as mock_upload:

        runner = CliRunner()
        result = runner.invoke(main, ["pull", "--days", "1"])

        assert result.exit_code == 0, result.output
        assert mock_metrics.called
        assert mock_workouts.called
        assert mock_upload.call_count == 2


def test_pull_requires_days_or_date_range():
    with patch("health_sync.cli.load_config", return_value=MOCK_CONFIG):
        runner = CliRunner()
        result = runner.invoke(main, ["pull"])
        assert result.exit_code != 0


def test_pull_with_from_to_dates():
    with patch("health_sync.cli.load_config", return_value=MOCK_CONFIG), \
         patch("health_sync.cli.pull_health_metrics", return_value=MOCK_RPC), \
         patch("health_sync.cli.pull_workouts", return_value=MOCK_RPC), \
         patch("health_sync.cli.upload_bronze", return_value="bronze/metrics/.../file.json"):

        runner = CliRunner()
        result = runner.invoke(main, ["pull", "--from", "2026-01-01", "--to", "2026-01-07"])
        assert result.exit_code == 0, result.output
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_cli.py -v
```

Expected: `FAILED` — `ModuleNotFoundError: No module named 'health_sync.cli'`

- [ ] **Step 3: Implement cli/health_sync/cli.py**

```python
from __future__ import annotations
import json
import sys
from datetime import datetime, timedelta, timezone

import boto3
import click

from .config import load_config
from .s3_uploader import upload_bronze
from .tcp_client import pull_health_metrics, pull_workouts

CORE_METRICS = [
    "heart_rate",
    "step_count",
    "heart_rate_variability_sdnn",
    "sleep_analysis",
    "resting_heart_rate",
]


@click.group()
def main() -> None:
    """Apple Health data sync CLI."""


@main.command()
@click.option("--days", default=None, type=int, help="Pull last N days")
@click.option("--from", "from_date", default=None, help="Start date YYYY-MM-DD")
@click.option("--to", "to_date", default=None, help="End date YYYY-MM-DD")
def pull(days: int | None, from_date: str | None, to_date: str | None) -> None:
    """Pull health data from iPhone and upload to Bronze S3."""
    if days is None and not (from_date and to_date):
        click.echo("Provide --days or both --from and --to", err=True)
        sys.exit(1)

    cfg = load_config()
    now = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)

    if days is not None:
        start, end = now - timedelta(days=days), now
    else:
        start = datetime.fromisoformat(from_date).replace(tzinfo=timezone.utc)
        end = datetime.fromisoformat(to_date).replace(tzinfo=timezone.utc)

    click.echo(f"Pulling {start.date()} → {end.date()} from {cfg.iphone.host}:{cfg.iphone.port}")

    metrics_resp = pull_health_metrics(cfg.iphone.host, cfg.iphone.port, start, end, CORE_METRICS)
    metrics_key = upload_bronze(cfg.aws.bucket, cfg.aws.region, start, end, "metrics", metrics_resp)
    click.echo(f"  metrics → s3://{cfg.aws.bucket}/{metrics_key}")

    workouts_resp = pull_workouts(cfg.iphone.host, cfg.iphone.port, start, end)
    workouts_key = upload_bronze(cfg.aws.bucket, cfg.aws.region, start, end, "workouts", workouts_resp)
    click.echo(f"  workouts → s3://{cfg.aws.bucket}/{workouts_key}")


@main.command("build-gold")
@click.option("--date", required=True, help="Date YYYY-MM-DD to rebuild Gold for")
def build_gold(date: str) -> None:
    """Manually trigger Gold layer rebuild for a specific date via Lambda invoke."""
    cfg = load_config()
    client = boto3.client("lambda", region_name=cfg.aws.region)
    client.invoke(
        FunctionName="health-silver-to-gold",
        InvocationType="RequestResponse",
        Payload=json.dumps({"date": date}).encode(),
    )
    click.echo(f"Gold rebuilt for {date}")
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
pytest tests/test_cli.py -v
```

Expected: `3 passed`

- [ ] **Step 5: Run all tests so far**

```bash
pytest -v
```

Expected: `8 passed`

- [ ] **Step 6: Commit**

```bash
git add cli/health_sync/cli.py tests/test_cli.py
git commit -m "feat: health-sync CLI with pull and build-gold commands"
```

---

## Task 6: Lambda 1 — Bronze → Silver

**Files:**
- Create: `lambdas/bronze_to_silver/handler.py`
- Create: `tests/test_bronze_to_silver.py`

> **Assumption:** The TCP server response wraps health data as a JSON string in `result.content[0].text`. The inner JSON has structure `{"data": {"metrics": [{"name": "...", "units": "...", "data": [{"date": "...", "qty": 0.0, "source": "..."}]}]}}`. If your smoke test in Task 3 reveals a different structure, adjust the `_extract_rows` function below.

- [ ] **Step 1: Write the failing test**

```python
# tests/test_bronze_to_silver.py
import io
import json

import boto3
import pandas as pd
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

REGION = "eu-central-1"
BUCKET = "test-bucket"

BRONZE_KEY = "bronze/metrics/year=2026/month=04/day=09/pull_20260409T120000Z.json"

SAMPLE_ENVELOPE = {
    "pulled_at": "2026-04-09T12:00:00+00:00",
    "source": "tcp",
    "date_from": "2026-04-09",
    "date_to": "2026-04-09",
    "data": {
        "jsonrpc": "2.0",
        "id": "x",
        "result": {
            "content": [
                {
                    "type": "text",
                    "text": json.dumps({
                        "data": {
                            "metrics": [
                                {
                                    "name": "heart_rate",
                                    "units": "count/min",
                                    "data": [
                                        {"date": "2026-04-09 08:32:00 +0000", "qty": 62.0, "source": "Apple Watch"},
                                        {"date": "2026-04-09 09:00:00 +0000", "qty": 68.0, "source": "Apple Watch"},
                                    ],
                                },
                                {
                                    "name": "step_count",
                                    "units": "count",
                                    "data": [
                                        {"date": "2026-04-09 08:00:00 +0000", "qty": 250.0, "source": "iPhone"},
                                    ],
                                },
                            ]
                        }
                    }),
                }
            ]
        },
    },
}


@pytest.fixture()
def s3_with_bronze():
    with mock_aws():
        s3 = boto3.client("s3", region_name=REGION)
        s3.create_bucket(
            Bucket=BUCKET,
            CreateBucketConfiguration={"LocationConstraint": REGION},
        )
        s3.put_object(
            Bucket=BUCKET,
            Key=BRONZE_KEY,
            Body=json.dumps(SAMPLE_ENVELOPE).encode(),
        )
        yield s3


def test_process_writes_parquet_to_silver(s3_with_bronze):
    import os
    os.environ["AWS_DEFAULT_REGION"] = REGION

    from bronze_to_silver.handler import _process
    _process(BUCKET, BRONZE_KEY)

    silver_key = "silver/metrics/year=2026/month=04/day=09/metrics.parquet"
    obj = s3_with_bronze.get_object(Bucket=BUCKET, Key=silver_key)
    df = pq.read_table(io.BytesIO(obj["Body"].read())).to_pandas()

    assert len(df) == 3
    assert set(df["metric_name"]) == {"heart_rate", "step_count"}


def test_process_silver_schema(s3_with_bronze):
    import os
    os.environ["AWS_DEFAULT_REGION"] = REGION

    from bronze_to_silver.handler import _process
    _process(BUCKET, BRONZE_KEY)

    silver_key = "silver/metrics/year=2026/month=04/day=09/metrics.parquet"
    obj = s3_with_bronze.get_object(Bucket=BUCKET, Key=silver_key)
    df = pq.read_table(io.BytesIO(obj["Body"].read())).to_pandas()

    assert set(df.columns) >= {"metric_name", "ts", "value", "unit", "source", "pulled_at"}
    hr_rows = df[df["metric_name"] == "heart_rate"]
    assert list(sorted(hr_rows["value"].tolist())) == [62.0, 68.0]
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_bronze_to_silver.py -v
```

Expected: `FAILED` — `ModuleNotFoundError: No module named 'bronze_to_silver'`

- [ ] **Step 3: Implement lambdas/bronze_to_silver/handler.py**

```python
from __future__ import annotations
import io
import json
import os
import re
from urllib.parse import unquote_plus

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

s3 = boto3.client("s3")


def handler(event: dict, context) -> None:
    """Lambda entry point — called by S3 ObjectCreated event."""
    for record in event["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        key = unquote_plus(record["s3"]["object"]["key"])
        _process(bucket, key)


def _process(bucket: str, key: str) -> None:
    """Read one Bronze JSON file and write normalized Silver Parquet."""
    obj = s3.get_object(Bucket=bucket, Key=key)
    envelope = json.loads(obj["Body"].read())

    pulled_at = envelope["pulled_at"]
    rpc_response = envelope["data"]

    rows = _extract_rows(rpc_response, pulled_at)
    if not rows:
        print(f"No rows extracted from {key}, skipping")
        return

    df = pd.DataFrame(rows)
    df["ts"] = pd.to_datetime(df["ts"], utc=True)
    df["pulled_at"] = pd.to_datetime(df["pulled_at"], utc=True)

    match = re.search(r"year=(\d+)/month=(\d+)/day=(\d+)", key)
    year, month, day = match.group(1), match.group(2), match.group(3)
    silver_key = f"silver/metrics/year={year}/month={month}/day={day}/metrics.parquet"

    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(df), buf)
    buf.seek(0)

    s3.put_object(Bucket=bucket, Key=silver_key, Body=buf.read())
    print(f"Written {len(rows)} rows → {silver_key}")


def _extract_rows(rpc_response: dict, pulled_at: str) -> list[dict]:
    """Parse MCP-style JSON-RPC result into flat row dicts."""
    try:
        content_text = rpc_response["result"]["content"][0]["text"]
        health_data = json.loads(content_text)
        metrics = health_data["data"]["metrics"]
    except (KeyError, IndexError, json.JSONDecodeError) as exc:
        print(f"Unexpected response structure: {exc}")
        return []

    rows: list[dict] = []
    for metric in metrics:
        name = metric.get("name", "")
        units = metric.get("units", "")
        for entry in metric.get("data", []):
            rows.append({
                "metric_name": name,
                "ts": entry["date"],
                "value": float(entry.get("qty", 0.0)),
                "unit": units,
                "source": entry.get("source", ""),
                "pulled_at": pulled_at,
            })
    return rows
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
pytest tests/test_bronze_to_silver.py -v
```

Expected: `2 passed`

- [ ] **Step 5: Run full test suite**

```bash
pytest -v
```

Expected: `10 passed`

- [ ] **Step 6: Commit**

```bash
git add lambdas/bronze_to_silver/handler.py tests/test_bronze_to_silver.py
git commit -m "feat: Lambda bronze-to-silver JSON normalization to Parquet"
```

---

## Task 7: Lambda 2 — Silver → Gold

**Files:**
- Create: `lambdas/silver_to_gold/handler.py`
- Create: `tests/test_silver_to_gold.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/test_silver_to_gold.py
import io
from datetime import date

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

REGION = "eu-central-1"
BUCKET = "test-bucket"

SILVER_DF = pd.DataFrame([
    {"metric_name": "heart_rate", "ts": pd.Timestamp("2026-04-09 08:00:00", tz="UTC"),
     "value": 60.0, "unit": "count/min", "source": "Apple Watch",
     "pulled_at": pd.Timestamp("2026-04-09 12:00:00", tz="UTC")},
    {"metric_name": "heart_rate", "ts": pd.Timestamp("2026-04-09 09:00:00", tz="UTC"),
     "value": 80.0, "unit": "count/min", "source": "Apple Watch",
     "pulled_at": pd.Timestamp("2026-04-09 12:00:00", tz="UTC")},
    {"metric_name": "step_count", "ts": pd.Timestamp("2026-04-09 08:00:00", tz="UTC"),
     "value": 500.0, "unit": "count", "source": "iPhone",
     "pulled_at": pd.Timestamp("2026-04-09 12:00:00", tz="UTC")},
])


@pytest.fixture()
def s3_with_silver():
    with mock_aws():
        s3 = boto3.client("s3", region_name=REGION)
        s3.create_bucket(
            Bucket=BUCKET,
            CreateBucketConfiguration={"LocationConstraint": REGION},
        )
        buf = io.BytesIO()
        pq.write_table(pa.Table.from_pandas(SILVER_DF), buf)
        buf.seek(0)
        s3.put_object(
            Bucket=BUCKET,
            Key="silver/metrics/year=2026/month=04/day=09/metrics.parquet",
            Body=buf.read(),
        )
        yield s3


def test_build_gold_writes_parquet(s3_with_silver):
    import os
    os.environ["BUCKET_NAME"] = BUCKET
    os.environ["AWS_DEFAULT_REGION"] = REGION

    from silver_to_gold.handler import _build_gold
    _build_gold(BUCKET, date(2026, 4, 9))

    obj = s3_with_silver.get_object(
        Bucket=BUCKET,
        Key="gold/daily_summary/year=2026/month=04/day=09/summary.parquet",
    )
    df = pq.read_table(io.BytesIO(obj["Body"].read())).to_pandas()

    assert len(df) == 2  # heart_rate + step_count
    assert set(df.columns) >= {"date", "metric_name", "avg_value", "min_value", "max_value", "sample_count", "unit"}


def test_build_gold_correct_aggregates(s3_with_silver):
    import os
    os.environ["BUCKET_NAME"] = BUCKET
    os.environ["AWS_DEFAULT_REGION"] = REGION

    from silver_to_gold.handler import _build_gold
    _build_gold(BUCKET, date(2026, 4, 9))

    obj = s3_with_silver.get_object(
        Bucket=BUCKET,
        Key="gold/daily_summary/year=2026/month=04/day=09/summary.parquet",
    )
    df = pq.read_table(io.BytesIO(obj["Body"].read())).to_pandas()
    hr = df[df["metric_name"] == "heart_rate"].iloc[0]

    assert hr["avg_value"] == 70.0
    assert hr["min_value"] == 60.0
    assert hr["max_value"] == 80.0
    assert hr["sample_count"] == 2


def test_build_gold_skips_missing_silver(s3_with_silver):
    import os
    os.environ["BUCKET_NAME"] = BUCKET
    os.environ["AWS_DEFAULT_REGION"] = REGION

    from silver_to_gold.handler import _build_gold
    # Date with no Silver data — should not raise
    _build_gold(BUCKET, date(2026, 1, 1))
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_silver_to_gold.py -v
```

Expected: `FAILED` — `ModuleNotFoundError: No module named 'silver_to_gold'`

- [ ] **Step 3: Implement lambdas/silver_to_gold/handler.py**

```python
from __future__ import annotations
import io
import os
from datetime import date, datetime, timedelta, timezone

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

s3 = boto3.client("s3")


def handler(event: dict, context) -> None:
    """Lambda entry point — called by EventBridge or manual CLI invoke."""
    bucket = os.environ["BUCKET_NAME"]
    if "date" in event:
        target_date = date.fromisoformat(event["date"])
    else:
        target_date = (datetime.now(timezone.utc) - timedelta(days=1)).date()
    _build_gold(bucket, target_date)


def _build_gold(bucket: str, target_date: date) -> None:
    """Read Silver Parquet for target_date and write Gold daily aggregate."""
    year = f"{target_date.year:04d}"
    month = f"{target_date.month:02d}"
    day = f"{target_date.day:02d}"

    silver_key = f"silver/metrics/year={year}/month={month}/day={day}/metrics.parquet"
    try:
        obj = s3.get_object(Bucket=bucket, Key=silver_key)
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
            print(f"No Silver data for {target_date}, skipping")
            return
        raise

    df = pq.read_table(io.BytesIO(obj["Body"].read())).to_pandas()

    gold_df = (
        df.groupby("metric_name", as_index=False)
        .agg(
            avg_value=("value", "mean"),
            min_value=("value", "min"),
            max_value=("value", "max"),
            sample_count=("value", "count"),
            unit=("unit", "first"),
        )
    )
    gold_df["date"] = target_date.isoformat()

    gold_key = f"gold/daily_summary/year={year}/month={month}/day={day}/summary.parquet"
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(gold_df), buf)
    buf.seek(0)

    s3.put_object(Bucket=bucket, Key=gold_key, Body=buf.read())
    print(f"Written Gold for {target_date} → {gold_key}")
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
pytest tests/test_silver_to_gold.py -v
```

Expected: `3 passed`

- [ ] **Step 5: Run full test suite**

```bash
pytest -v
```

Expected: `13 passed`

- [ ] **Step 6: Commit**

```bash
git add lambdas/silver_to_gold/handler.py tests/test_silver_to_gold.py
git commit -m "feat: Lambda silver-to-gold daily aggregate"
```

---

## Task 8: CDK Stack

**Files:**
- Create: `cdk/app.py`
- Create: `cdk/stacks/health_lake_stack.py`
- Create: `cdk/stacks/__init__.py`

> **Prerequisite:** Docker must be running — CDK uses it to bundle Lambda dependencies matching the Lambda runtime.

- [ ] **Step 1: Install CDK CLI and Python deps**

```bash
npm install -g aws-cdk
pip install -r cdk/requirements.txt
```

Expected: CDK CLI available: `cdk --version`

- [ ] **Step 2: Create cdk/stacks/__init__.py**

```python
```

- [ ] **Step 3: Create cdk/app.py**

```python
#!/usr/bin/env python3
import aws_cdk as cdk
from stacks.health_lake_stack import HealthLakeStack

app = cdk.App()
HealthLakeStack(app, "HealthLakeStack",
    env=cdk.Environment(
        account=app.node.try_get_context("account"),
        region=app.node.try_get_context("region") or "eu-central-1",
    ),
)
app.synth()
```

- [ ] **Step 4: Create cdk/stacks/health_lake_stack.py**

```python
from __future__ import annotations
import aws_cdk as cdk
from aws_cdk import (
    Duration,
    RemovalPolicy,
    Stack,
    aws_athena as athena,
    aws_events as events,
    aws_events_targets as targets,
    aws_glue as glue,
    aws_iam as iam,
    aws_lambda as lambda_,
    aws_s3 as s3,
    aws_s3_notifications as s3n,
)
from aws_cdk.aws_lambda_python_alpha import PythonFunction, PythonLayerVersion
from constructs import Construct


class HealthLakeStack(Stack):
    def __init__(self, scope: Construct, id: str, **kwargs) -> None:
        super().__init__(scope, id, **kwargs)

        # ── S3 ──────────────────────────────────────────────────────────────
        bucket = s3.Bucket(
            self, "HealthDataLake",
            bucket_name=f"health-data-lake-{self.account}",
            versioned=True,
            removal_policy=RemovalPolicy.RETAIN,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
        )
        athena_bucket = s3.Bucket(
            self, "AthenaResults",
            bucket_name=f"health-athena-results-{self.account}",
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )

        # ── Lambda layer (pyarrow + pandas) ─────────────────────────────────
        # CDK uses Docker to install requirements.txt matching Python 3.12 runtime
        layer = PythonLayerVersion(
            self, "DataLayer",
            entry="lambdas/layer",
            compatible_runtimes=[lambda_.Runtime.PYTHON_3_12],
            description="pyarrow and pandas for health data transforms",
        )

        # ── Lambda 1: Bronze → Silver (S3-triggered) ────────────────────────
        bronze_to_silver = PythonFunction(
            self, "BronzeToSilver",
            function_name="health-bronze-to-silver",
            entry="lambdas/bronze_to_silver",
            runtime=lambda_.Runtime.PYTHON_3_12,
            index="handler.py",
            handler="handler",
            layers=[layer],
            timeout=Duration.minutes(5),
            memory_size=512,
            environment={"BUCKET_NAME": bucket.bucket_name},
        )
        bucket.grant_read_write(bronze_to_silver)
        bucket.add_event_notification(
            s3.EventType.OBJECT_CREATED,
            s3n.LambdaDestination(bronze_to_silver),
            s3.NotificationKeyFilter(prefix="bronze/"),
        )

        # ── Lambda 2: Silver → Gold (daily schedule) ─────────────────────────
        silver_to_gold = PythonFunction(
            self, "SilverToGold",
            function_name="health-silver-to-gold",
            entry="lambdas/silver_to_gold",
            runtime=lambda_.Runtime.PYTHON_3_12,
            index="handler.py",
            handler="handler",
            layers=[layer],
            timeout=Duration.minutes(5),
            memory_size=512,
            environment={"BUCKET_NAME": bucket.bucket_name},
        )
        bucket.grant_read_write(silver_to_gold)
        events.Rule(
            self, "DailyGoldBuild",
            schedule=events.Schedule.cron(minute="0", hour="2"),
        ).add_target(targets.LambdaFunction(silver_to_gold))

        # ── Glue catalog ─────────────────────────────────────────────────────
        glue.CfnDatabase(
            self, "HealthGlueDB",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name="health",
                description="Apple Health data lake",
            ),
        )

        # ── Athena workgroup ─────────────────────────────────────────────────
        athena.CfnWorkGroup(
            self, "HealthWorkgroup",
            name="health",
            work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                result_configuration=athena.CfnWorkGroup.ResultConfigurationProperty(
                    output_location=f"s3://{athena_bucket.bucket_name}/results/",
                ),
            ),
        )

        # ── CLI IAM user ─────────────────────────────────────────────────────
        cli_user = iam.User(self, "CliUser", user_name="health-sync-cli")
        cli_user.add_to_policy(iam.PolicyStatement(
            actions=["s3:PutObject"],
            resources=[f"{bucket.bucket_arn}/bronze/*"],
        ))
        cli_user.add_to_policy(iam.PolicyStatement(
            actions=["glue:BatchCreatePartition", "glue:GetTable", "glue:GetDatabase"],
            resources=["*"],
        ))
        cli_user.add_to_policy(iam.PolicyStatement(
            actions=["athena:StartQueryExecution", "athena:GetQueryExecution"],
            resources=["*"],
        ))
        cli_user.add_to_policy(iam.PolicyStatement(
            actions=["s3:PutObject", "s3:GetObject"],
            resources=[f"{athena_bucket.bucket_arn}/*"],
        ))
        silver_to_gold.grant_invoke(cli_user)

        # ── Outputs ──────────────────────────────────────────────────────────
        cdk.CfnOutput(self, "DataBucket", value=bucket.bucket_name)
        cdk.CfnOutput(self, "AthenaBucket", value=athena_bucket.bucket_name)
        cdk.CfnOutput(self, "AthenaWorkgroup", value="health")
```

- [ ] **Step 5: Synthesize to verify CDK compiles**

```bash
cd cdk
cdk synth
```

Expected: CloudFormation template printed to stdout. No errors. A `cdk.out/` directory is created.

- [ ] **Step 6: Commit**

```bash
cd ..
git add cdk/
git commit -m "feat: CDK stack for S3, Lambda, Glue, Athena, EventBridge"
```

---

## Task 9: Deploy and First Smoke Test

> **Prerequisites:**
> - AWS CLI configured (`aws configure`) with credentials for your account
> - Docker running (for Lambda bundling)
> - iPhone on same Wi-Fi, Health Auto Export app open
> - `~/.config/health-sync/config.toml` created from `.env.example`

- [ ] **Step 1: Bootstrap CDK for your account (once per account/region)**

```bash
cd cdk
cdk bootstrap aws://YOUR_ACCOUNT_ID/eu-central-1
```

Expected: `✅  Environment aws://YOUR_ACCOUNT_ID/eu-central-1 bootstrapped.`

- [ ] **Step 2: Deploy the stack**

```bash
cdk deploy
```

Expected: Stack deploys, outputs printed:
```
Outputs:
HealthLakeStack.DataBucket = health-data-lake-YOUR_ACCOUNT_ID
HealthLakeStack.AthenaBucket = health-athena-results-YOUR_ACCOUNT_ID
HealthLakeStack.AthenaWorkgroup = health
```

- [ ] **Step 3: Create IAM access key for CLI user**

```bash
aws iam create-access-key --user-name health-sync-cli
```

Copy `AccessKeyId` and `SecretAccessKey`. Add to `~/.aws/credentials` as a new profile named `health-sync`:
```ini
[health-sync]
aws_access_key_id = AKIA...
aws_secret_access_key = ...
```

Set it as default for the CLI session:
```bash
export AWS_PROFILE=health-sync
```

- [ ] **Step 4: Install CLI locally**

```bash
cd ..
pip install -e .
health-sync --help
```

Expected: Help text showing `pull` and `build-gold` commands.

- [ ] **Step 5: Pull the last 7 days**

```bash
health-sync pull --days 7
```

Expected output:
```
Pulling 2026-04-02 → 2026-04-09 from 192.168.1.X:9000
  metrics → s3://health-data-lake-ACCOUNT/bronze/metrics/year=2026/month=04/day=09/pull_...json
  workouts → s3://health-data-lake-ACCOUNT/bronze/workouts/year=2026/month=04/day=09/pull_...json
```

- [ ] **Step 6: Wait ~30 seconds then verify Silver was created**

```bash
aws s3 ls s3://health-data-lake-YOUR_ACCOUNT_ID/silver/metrics/ --recursive
```

Expected: At least one `metrics.parquet` file listed.

- [ ] **Step 7: Manually trigger Gold for today**

```bash
health-sync build-gold --date 2026-04-09
```

Expected: `Gold rebuilt for 2026-04-09`

Verify:
```bash
aws s3 ls s3://health-data-lake-YOUR_ACCOUNT_ID/gold/ --recursive
```

Expected: A `summary.parquet` file listed.

- [ ] **Step 8: Register Glue partitions and run first Athena query**

Open the AWS Athena console → select workgroup `health` → run:

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS health.silver_metrics (
  metric_name STRING,
  ts          TIMESTAMP,
  value       DOUBLE,
  unit        STRING,
  source      STRING,
  pulled_at   TIMESTAMP
)
PARTITIONED BY (year STRING, month STRING, day STRING)
STORED AS PARQUET
LOCATION 's3://health-data-lake-YOUR_ACCOUNT_ID/silver/metrics/';

MSCK REPAIR TABLE health.silver_metrics;

SELECT metric_name, COUNT(*) AS samples, AVG(value) AS avg_val
FROM health.silver_metrics
GROUP BY metric_name
ORDER BY samples DESC;
```

Expected: Results showing your health metrics with sample counts.

- [ ] **Step 9: Run Gold query**

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS health.gold_daily (
  metric_name  STRING,
  avg_value    DOUBLE,
  min_value    DOUBLE,
  max_value    DOUBLE,
  sample_count BIGINT,
  unit         STRING,
  date         STRING
)
PARTITIONED BY (year STRING, month STRING, day STRING)
STORED AS PARQUET
LOCATION 's3://health-data-lake-YOUR_ACCOUNT_ID/gold/daily_summary/';

MSCK REPAIR TABLE health.gold_daily;

SELECT date, metric_name, avg_value, sample_count
FROM health.gold_daily
ORDER BY date DESC, metric_name;
```

Expected: Daily summary rows for each metric.

- [ ] **Step 10: Commit final state**

```bash
git add .
git commit -m "feat: end-to-end health data lake deployed and verified"
```

---

## Self-Review Checklist

| Spec requirement | Task |
|---|---|
| CLI pulls via TCP JSON-RPC | Task 3, 5 |
| Bronze: raw JSON with metadata envelope | Task 4 |
| Silver: flat normalized Parquet | Task 6 |
| Gold: daily aggregates Parquet | Task 7 |
| S3 ObjectCreated triggers Bronze→Silver | Task 8 |
| EventBridge daily schedule for Silver→Gold | Task 8 |
| Glue catalog registers all three tables | Task 8, 9 |
| Athena workgroup with results bucket | Task 8, 9 |
| CDK provisions all infra | Task 8 |
| CLI IAM with least-privilege | Task 8 |
| Manual Gold rebuild via `build-gold` CLI command | Task 5, 7 |
| Smoke test verifying end-to-end | Task 9 |
