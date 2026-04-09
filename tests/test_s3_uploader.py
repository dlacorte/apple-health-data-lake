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
