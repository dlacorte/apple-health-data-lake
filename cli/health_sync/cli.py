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
