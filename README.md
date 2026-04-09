# Apple Health Data Lake

A personal health data lake on AWS that pulls Apple Health data from an iPhone via TCP, stores it in a three-layer medallion architecture on S3, and makes it queryable via Amazon Athena SQL.

## Overview

```
iPhone (Health Auto Export app, TCP :9000)
        │
        │  health-sync pull  (Python CLI, runs on Mac)
        ▼
S3: Bronze  →  raw JSON as received from iPhone
        │  Lambda 1  (S3 ObjectCreated trigger)
        ▼
S3: Silver  →  normalized Parquet, one row per measurement
        │  Lambda 2  (daily at 02:00 UTC)
        ▼
S3: Gold    →  daily aggregates per metric
        │
        ▼
AWS Glue Data Catalog  →  Amazon Athena (SQL)
```

## Prerequisites

- [Health Auto Export](https://www.healthexportapp.com) installed on iPhone (TCP server enabled)
- AWS account with CDK bootstrapped
- Python 3.12, Docker (for CDK bundling)

## Setup

**1. Install dependencies**

```bash
pip install -e ".[dev]"
pip install -r cdk/requirements.txt
```

**2. Configure**

```bash
mkdir -p ~/.config/health-sync
cat > ~/.config/health-sync/config.toml << 'EOF'
[iphone]
host = "192.168.x.x"   # your iPhone's local IP
port = 9000

[aws]
region = "eu-central-1"
bucket = "health-data-lake-YOUR_ACCOUNT_ID"
profile = "your-aws-profile"
EOF
```

**3. Deploy AWS infrastructure**

```bash
cdk deploy --profile your-aws-profile
```

After deploy, create access keys for the `health-sync-cli` IAM user in the AWS Console and add them to `~/.aws/credentials`.

**4. Create Athena tables**

Run these DDL statements in Athena (workgroup: `health`):

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS health.silver_metrics (
  metric_name string, ts timestamp, value double,
  unit string, source string, pulled_at timestamp
)
PARTITIONED BY (year string, month string, day string)
STORED AS PARQUET
LOCATION 's3://health-data-lake-ACCOUNT_ID/silver/metrics/';

CREATE EXTERNAL TABLE IF NOT EXISTS health.gold_daily (
  metric_name string, avg_value double, min_value double,
  max_value double, sample_count bigint, unit string, date string
)
PARTITIONED BY (year string, month string, day string)
STORED AS PARQUET
LOCATION 's3://health-data-lake-ACCOUNT_ID/gold/daily_summary/';

MSCK REPAIR TABLE health.silver_metrics;
MSCK REPAIR TABLE health.gold_daily;
```

## Usage

```bash
# Pull last 7 days from iPhone (must be on same Wi-Fi, app in foreground)
health-sync pull --days 7

# Pull a specific date range
health-sync pull --from 2024-01-01 --to 2024-12-31

# Test connection without uploading to S3
health-sync peek --host 192.168.x.x --port 9000 --days 1

# Manually rebuild Gold layer for a specific date
health-sync build-gold --date 2026-04-09
```

## Example Queries

```sql
-- Monthly resting heart rate trend
SELECT DATE_TRUNC('month', CAST(date AS DATE)) AS month,
       ROUND(AVG(avg_value), 1) AS resting_hr
FROM gold_daily
WHERE metric_name = 'resting_heart_rate'
GROUP BY 1 ORDER BY 1;

-- HRV over the last 30 days
SELECT date, ROUND(avg_value, 1) AS hrv_ms
FROM gold_daily
WHERE metric_name = 'heart_rate_variability'
  AND CAST(date AS DATE) >= CURRENT_DATE - INTERVAL '30' DAY
ORDER BY date;

-- Daily steps this year
SELECT date, CAST(avg_value AS INT) AS steps
FROM gold_daily
WHERE metric_name = 'step_count'
  AND year = '2026'
ORDER BY date;
```

## Project Structure

```
├── cli/health_sync/        # health-sync CLI (click, boto3)
│   ├── cli.py
│   ├── config.py
│   ├── tcp_client.py
│   └── s3_uploader.py
├── lambdas/
│   ├── bronze_to_silver/   # S3-triggered normalization
│   └── silver_to_gold/     # Scheduled daily aggregation
├── cdk/                    # AWS CDK stack (Python)
│   ├── app.py
│   └── stacks/health_lake_stack.py
└── tests/                  # pytest test suite
```

## Metrics Available

`heart_rate`, `resting_heart_rate`, `heart_rate_variability`, `step_count`, `sleep_analysis`

## Running Tests

```bash
pytest tests/ -v
```
