# Apple Health Data Lake — Design Spec

**Date:** 2026-04-09  
**Status:** Approved

---

## Overview

A personal health data lake on AWS that pulls Apple Health data from an iPhone via the Health Auto Export TCP server, stores it in a three-layer medallion architecture on S3, and makes it queryable via Amazon Athena SQL.

---

## Architecture

```
iPhone (Health Auto Export app, TCP :9000)
         │
         │  JSON-RPC pull (manual CLI)
         ▼
┌─────────────────────────────────────────────────┐
│  health-sync CLI (Python, runs on Mac)          │
│  Connects to iPhone on local Wi-Fi              │
└──────────────┬──────────────────────────────────┘
               │  s3:PutObject
               ▼
┌─────────────────────────────────────────────────┐
│  S3: health-data-lake-{account-id}              │
│                                                 │
│  bronze/metrics/year=/month=/day=/              │
│    └── raw JSON as received from iPhone         │
│                      │ S3 ObjectCreated trigger │
│                      ▼                          │
│  silver/metrics/year=/month=/day=/              │
│    └── flat normalized Parquet                  │
│                      │ EventBridge daily 02:00  │
│                      ▼                          │
│  gold/daily_summary/year=/month=/day=/          │
│    └── per-metric daily aggregates Parquet      │
└─────────────────────────────────────────────────┘
               │
               ▼
  AWS Glue Data Catalog  →  Amazon Athena (SQL)
```

---

## Data Source

**Health Auto Export TCP Server**
- Protocol: JSON-RPC 2.0 over TCP, port 9000
- Device must be on same local Wi-Fi as the Mac running the CLI
- App must be active/foreground on iPhone
- No TLS, no authentication
- Message limit: ~8 KB per response; one message per connection

**Initial metrics (Phase 1):**
- `health_metrics`: steps, heart rate, HRV, sleep analysis, resting heart rate
- `workouts`: type, duration, distance, calories

**Future phases:** symptoms, ECG, state of mind, medications, cycle tracking.

---

## Medallion Layers

### Bronze — Raw JSON

Exactly what the TCP server returns, wrapped with pull metadata. Never modified after write.

**S3 path:** `bronze/metrics/year=YYYY/month=MM/day=DD/pull_{timestamp}.json`

**Schema:**
```json
{
  "pulled_at": "2026-04-09T12:00:00Z",
  "source": "tcp",
  "date_from": "2026-04-08",
  "date_to": "2026-04-09",
  "data": { ...raw TCP response... }
}
```

---

### Silver — Normalized Parquet

Flat, typed, one row per metric per timestamp. Written by Lambda 1.

**S3 path:** `silver/metrics/year=YYYY/month=MM/day=DD/metrics.parquet`

**Schema:**

| Column | Type | Description |
|---|---|---|
| `metric_name` | string | e.g. `heart_rate`, `step_count` |
| `ts` | timestamp | Measurement timestamp (UTC) |
| `value` | double | Numeric value |
| `unit` | string | e.g. `count/min`, `count` |
| `source` | string | e.g. `Apple Watch` |
| `pulled_at` | timestamp | When CLI pulled this data |

---

### Gold — Daily Aggregates

One row per metric per day. Written by Lambda 2.

**S3 path:** `gold/daily_summary/year=YYYY/month=MM/day=DD/summary.parquet`

**Schema:**

| Column | Type | Description |
|---|---|---|
| `date` | date | Calendar date |
| `metric_name` | string | e.g. `heart_rate` |
| `avg_value` | double | Daily average |
| `min_value` | double | Daily minimum |
| `max_value` | double | Daily maximum |
| `sample_count` | int | Number of measurements |
| `unit` | string | Metric unit |

---

## Components

### CLI — `health-sync` (Python + click)

Runs manually on Mac. Connects to iPhone, pulls data, uploads Bronze JSON to S3.

**Commands:**
```bash
health-sync pull --days 7                          # Pull last 7 days
health-sync pull --from 2026-01-01 --to 2026-04-09 # Pull date range
health-sync build-gold --date 2026-04-09           # Manually trigger Gold rebuild
```

**Configuration:** `~/.config/health-sync/config.toml`
```toml
[iphone]
host = "192.168.1.42"
port = 9000

[aws]
region = "eu-central-1"
bucket = "health-data-lake-{account-id}"
```

**Internal modules:**
- `tcp_client.py` — JSON-RPC over TCP socket, one connection per request
- `s3_uploader.py` — wraps boto3, adds metadata envelope, uploads Bronze JSON
- `cli.py` — click command definitions

---

### Lambda 1 — Bronze → Silver

- **Trigger:** S3 `ObjectCreated` on prefix `bronze/`
- **Runtime:** Python 3.12
- **Dependencies:** `pyarrow`, `pandas` via Lambda layer
- **Idempotent:** Re-processing same Bronze file produces same Silver output
- **Output:** Parquet written to corresponding `silver/` partition

---

### Lambda 2 — Silver → Gold

- **Trigger:** EventBridge scheduled rule — daily at 02:00 UTC
- **Runtime:** Python 3.12
- **Dependencies:** `pyarrow`, `pandas` via Lambda layer
- **Logic:** Reads previous day's Silver partition, computes per-metric aggregates (avg, min, max, count), writes Gold Parquet
- **Also invocable manually** via `health-sync build-gold --date {date}`

---

### AWS Glue Data Catalog

Database: `health`

| Table | S3 prefix | Format |
|---|---|---|
| `bronze_metrics` | `bronze/metrics/` | JSON |
| `silver_metrics` | `silver/metrics/` | Parquet |
| `gold_daily` | `gold/daily_summary/` | Parquet |

Partition discovery: `MSCK REPAIR TABLE` run after each CLI pull, or via scheduled Glue Crawler.

---

### Amazon Athena

Query engine over S3. No database server. Results written to `s3://.../athena-results/`.

Example queries:
```sql
-- Weekly average resting heart rate
SELECT date_trunc('week', date) AS week, avg(avg_value) AS avg_rhr
FROM gold_daily
WHERE metric_name = 'resting_heart_rate'
GROUP BY 1 ORDER BY 1;

-- All heart rate readings on a specific day
SELECT ts, value FROM silver_metrics
WHERE metric_name = 'heart_rate'
  AND year = '2026' AND month = '04' AND day = '09'
ORDER BY ts;
```

---

## Infrastructure — AWS CDK (Python)

**Stack:** `HealthLakeStack`

Provisions:
- S3 bucket with versioning enabled
- Glue database + table definitions
- Lambda 1 with S3 event notification on `bronze/` prefix
- Lambda 2 with EventBridge scheduled rule (daily 02:00 UTC)
- Lambda layer for `pyarrow` + `pandas`
- IAM roles with least-privilege policies:
  - CLI role: `s3:PutObject` on `bronze/`, `glue:BatchCreatePartition` + `athena:StartQueryExecution` for partition repair
  - Lambda 1 role: `s3:GetObject` bronze, `s3:PutObject` silver, `glue:*` on health database
  - Lambda 2 role: `s3:GetObject` silver, `s3:PutObject` gold, `glue:*`
- Athena workgroup + results bucket

**Project layout:**
```
health-app/
├── cdk/
│   ├── app.py
│   └── stacks/
│       └── health_lake_stack.py
├── lambdas/
│   ├── bronze_to_silver/
│   │   └── handler.py
│   └── silver_to_gold/
│       └── handler.py
├── cli/
│   └── health_sync/
│       ├── __init__.py
│       ├── tcp_client.py
│       ├── s3_uploader.py
│       └── cli.py
├── .env.example
└── pyproject.toml
```

**Deployment:**
```bash
cdk bootstrap   # once per AWS account/region
cdk deploy      # provisions all infrastructure
pip install -e cli/
health-sync pull --days 30   # first historical load
```

---

## Constraints & Limitations

- iPhone must be on the same local Wi-Fi as the Mac running `health-sync pull`
- Health Auto Export app must be active/foreground during pull
- TCP server has no TLS or auth — only use on trusted home network
- Gold layer covers only the previous day unless manually triggered via CLI
- Phase 1 covers steps, heart rate, HRV, sleep, workouts only

---

## Out of Scope (Phase 1)

- Real-time or streaming ingestion
- Dashboard / visualization layer
- Alerting or anomaly detection
- Symptoms, ECG, medications, state of mind (future phases)
- Multi-device support
