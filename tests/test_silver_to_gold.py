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
