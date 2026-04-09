# Apple Health Data Lake — IAM Design Spec

**Date:** 2026-04-09  
**Status:** Approved

---

## Context

The project uses two existing AWS profiles on the Mac:

| Profile | Purpose |
|---|---|
| `default` | Admin/deploy user — runs `cdk deploy`, has broad permissions |
| `cli-user` | Unrelated website project (S3 + CloudFront) — do not modify |

A new IAM user `health-sync-cli` is created by the CDK stack for all health data lake operations.

---

## Principals

### 1. `default` (existing IAM User)

Used exclusively for `cdk deploy`. No changes needed. Requires CloudFormation, IAM, Lambda, S3, Glue, Athena, EventBridge create/update permissions to provision the stack.

### 2. `health-sync-cli` (IAM User, created by CDK)

Used by the `health-sync` CLI on Mac for all day-to-day operations: uploading Bronze data, triggering Gold rebuilds, and querying Athena via CLI or VS Code.

After `cdk deploy`, access keys are generated manually in the AWS Console and added to `~/.aws/config` as profile `health-sync`.

**Permissions:**

| Action | Resource | Reason |
|---|---|---|
| `s3:PutObject` | `arn:aws:s3:::health-data-lake-{account}/bronze/*` | Upload raw iPhone data |
| `s3:GetObject` | `arn:aws:s3:::health-data-lake-{account}/bronze/*`<br>`arn:aws:s3:::health-data-lake-{account}/silver/*`<br>`arn:aws:s3:::health-data-lake-{account}/gold/*` | Athena reads S3 directly |
| `s3:ListBucket` | `arn:aws:s3:::health-data-lake-{account}` | Athena partition scans |
| `s3:PutObject`<br>`s3:GetObject`<br>`s3:ListBucket`<br>`s3:GetBucketLocation` | `arn:aws:s3:::health-athena-results-{account}/*` | Write and read Athena query results |
| `athena:StartQueryExecution`<br>`athena:GetQueryExecution`<br>`athena:GetQueryResults`<br>`athena:StopQueryExecution` | Workgroup `health` | Run SQL queries |
| `glue:GetDatabase`<br>`glue:GetTable`<br>`glue:GetTables`<br>`glue:BatchCreatePartition` | Database `health` | Read schema, register partitions |
| `lambda:InvokeFunction` | `health-silver-to-gold` | `health-sync build-gold` command |

### 3. Lambda Role — `health-bronze-to-silver`

Replaces the current `bucket.grant_read_write()` (full bucket access) with scoped permissions:

| Action | Resource |
|---|---|
| `s3:GetObject` | `bronze/*` |
| `s3:PutObject` | `silver/*` |
| `glue:GetDatabase`<br>`glue:GetTable`<br>`glue:BatchCreatePartition` | Database `health` |

### 4. Lambda Role — `health-silver-to-gold`

| Action | Resource |
|---|---|
| `s3:GetObject` | `silver/*` |
| `s3:PutObject` | `gold/*` |
| `glue:GetDatabase`<br>`glue:GetTable`<br>`glue:BatchCreatePartition` | Database `health` |

---

## CDK Changes Required

The current CDK stack uses `bucket.grant_read_write(lambda)` for both Lambdas — this grants full read+write on the entire bucket. This must be replaced with explicit `PolicyStatement` blocks scoped to the correct prefixes.

The `iam.User` construct for `health-sync-cli` stays, but its policy must be updated to cover all the permissions listed above (the current draft only covers `s3:PutObject` on bronze and partial Glue/Athena).

---

## Post-Deploy Setup

1. Go to AWS Console → IAM → Users → `health-sync-cli` → Security credentials → Create access key
2. Add to `~/.aws/config`:

```ini
[profile health-sync]
region = eu-central-1
output = json
```

3. Add to `~/.aws/credentials`:

```ini
[health-sync]
aws_access_key_id = <generated key>
aws_secret_access_key = <generated secret>
```

4. Add `profile` field to `~/.config/health-sync/config.toml`:

```toml
[aws]
region = "eu-central-1"
bucket = "health-data-lake-317447425242"
profile = "health-sync"
```

5. Update `s3_uploader.py` and `cli.py` to pass the profile to `boto3.Session`.

---

## Out of Scope

- IAM Identity Center / SSO (overkill for single-person personal project)
- Permission boundaries
- S3 bucket policies (block public access + versioning already configured in CDK)
- CloudTrail / access logging
