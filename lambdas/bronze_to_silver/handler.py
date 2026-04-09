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
    """Parse Health Auto Export JSON-RPC result into flat row dicts."""
    try:
        metrics = rpc_response["result"]["data"]["metrics"]
    except (KeyError, TypeError) as exc:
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
