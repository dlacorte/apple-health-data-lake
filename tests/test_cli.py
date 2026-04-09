from unittest.mock import patch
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
