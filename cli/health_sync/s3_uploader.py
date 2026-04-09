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
    profile: str | None = None,
) -> str:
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

    session = boto3.Session(profile_name=profile)
    session.client("s3", region_name=region).put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(envelope, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )

    return key
