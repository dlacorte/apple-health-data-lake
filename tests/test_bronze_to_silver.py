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

    # Data is partitioned by measurement date (2026-04-09 in test fixture)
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


def test_process_partitions_by_measurement_date(s3_with_bronze):
    """Multi-day Bronze file produces separate Silver partitions per day."""
    import os
    os.environ["AWS_DEFAULT_REGION"] = REGION

    # Add a second day of data to the envelope
    two_day_envelope = {
        "pulled_at": "2026-04-10T12:00:00+00:00",
        "source": "tcp",
        "date_from": "2026-04-09",
        "date_to": "2026-04-10",
        "data": {
            "jsonrpc": "2.0", "id": "x",
            "result": {"data": {"metrics": [
                {"name": "heart_rate", "units": "count/min", "data": [
                    {"date": "2026-04-09 08:00:00 +0000", "qty": 60.0, "source": "Watch"},
                    {"date": "2026-04-10 08:00:00 +0000", "qty": 65.0, "source": "Watch"},
                ]},
            ]}},
        },
    }
    multi_key = "bronze/metrics/year=2026/month=04/day=10/pull_20260410T120000Z.json"
    s3_with_bronze.put_object(Bucket=BUCKET, Key=multi_key, Body=json.dumps(two_day_envelope).encode())

    from bronze_to_silver.handler import _process
    _process(BUCKET, multi_key)

    day9 = s3_with_bronze.get_object(Bucket=BUCKET, Key="silver/metrics/year=2026/month=04/day=09/metrics.parquet")
    day10 = s3_with_bronze.get_object(Bucket=BUCKET, Key="silver/metrics/year=2026/month=04/day=10/metrics.parquet")

    assert len(pq.read_table(io.BytesIO(day9["Body"].read())).to_pandas()) == 1
    assert len(pq.read_table(io.BytesIO(day10["Body"].read())).to_pandas()) == 1
