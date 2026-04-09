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
