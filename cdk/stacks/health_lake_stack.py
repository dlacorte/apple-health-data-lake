from __future__ import annotations
import aws_cdk as cdk
from aws_cdk import (
    Duration,
    RemovalPolicy,
    Stack,
    aws_athena as athena,
    aws_events as events,
    aws_events_targets as targets,
    aws_glue as glue,
    aws_iam as iam,
    aws_lambda as lambda_,
    aws_s3 as s3,
    aws_s3_notifications as s3n,
)
from aws_cdk.aws_lambda_python_alpha import PythonFunction, PythonLayerVersion
from constructs import Construct


class HealthLakeStack(Stack):
    def __init__(self, scope: Construct, id: str, **kwargs) -> None:
        super().__init__(scope, id, **kwargs)

        # ── S3 ──────────────────────────────────────────────────────────────
        bucket = s3.Bucket(
            self, "HealthDataLake",
            bucket_name=f"health-data-lake-{self.account}",
            versioned=True,
            removal_policy=RemovalPolicy.RETAIN,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
        )
        athena_bucket = s3.Bucket(
            self, "AthenaResults",
            bucket_name=f"health-athena-results-{self.account}",
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )

        # ── Lambda layer (pyarrow + pandas) ─────────────────────────────────
        layer = PythonLayerVersion(
            self, "DataLayer",
            entry="lambdas/layer",
            compatible_runtimes=[lambda_.Runtime.PYTHON_3_12],
            description="pyarrow and pandas for health data transforms",
        )

        # ── Lambda 1: Bronze → Silver (S3-triggered) ────────────────────────
        bronze_to_silver = PythonFunction(
            self, "BronzeToSilver",
            function_name="health-bronze-to-silver",
            entry="lambdas/bronze_to_silver",
            runtime=lambda_.Runtime.PYTHON_3_12,
            index="handler.py",
            handler="handler",
            layers=[layer],
            timeout=Duration.minutes(5),
            memory_size=512,
            environment={"BUCKET_NAME": bucket.bucket_name},
        )
        bronze_to_silver.add_to_role_policy(iam.PolicyStatement(
            actions=["s3:GetObject"],
            resources=[f"{bucket.bucket_arn}/bronze/*"],
        ))
        bronze_to_silver.add_to_role_policy(iam.PolicyStatement(
            actions=["s3:PutObject"],
            resources=[f"{bucket.bucket_arn}/silver/*"],
        ))
        bucket.add_event_notification(
            s3.EventType.OBJECT_CREATED,
            s3n.LambdaDestination(bronze_to_silver),
            s3.NotificationKeyFilter(prefix="bronze/"),
        )

        # ── Lambda 2: Silver → Gold (daily schedule) ─────────────────────────
        silver_to_gold = PythonFunction(
            self, "SilverToGold",
            function_name="health-silver-to-gold",
            entry="lambdas/silver_to_gold",
            runtime=lambda_.Runtime.PYTHON_3_12,
            index="handler.py",
            handler="handler",
            layers=[layer],
            timeout=Duration.minutes(5),
            memory_size=512,
            environment={"BUCKET_NAME": bucket.bucket_name},
        )
        silver_to_gold.add_to_role_policy(iam.PolicyStatement(
            actions=["s3:GetObject"],
            resources=[f"{bucket.bucket_arn}/silver/*"],
        ))
        silver_to_gold.add_to_role_policy(iam.PolicyStatement(
            actions=["s3:PutObject"],
            resources=[f"{bucket.bucket_arn}/gold/*"],
        ))
        events.Rule(
            self, "DailyGoldBuild",
            schedule=events.Schedule.cron(minute="0", hour="2"),
        ).add_target(targets.LambdaFunction(silver_to_gold))

        # ── Glue catalog ─────────────────────────────────────────────────────
        glue.CfnDatabase(
            self, "HealthGlueDB",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name="health",
                description="Apple Health data lake",
            ),
        )

        # ── Athena workgroup ─────────────────────────────────────────────────
        athena.CfnWorkGroup(
            self, "HealthWorkgroup",
            name="health",
            work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                result_configuration=athena.CfnWorkGroup.ResultConfigurationProperty(
                    output_location=f"s3://{athena_bucket.bucket_name}/results/",
                ),
            ),
        )

        # ── CLI IAM user ─────────────────────────────────────────────────────
        cli_user = iam.User(self, "CliUser", user_name="health-sync-cli")

        # Bronze upload
        cli_user.add_to_policy(iam.PolicyStatement(
            actions=["s3:PutObject"],
            resources=[f"{bucket.bucket_arn}/bronze/*"],
        ))
        # Read all layers (Athena reads S3 directly)
        cli_user.add_to_policy(iam.PolicyStatement(
            actions=["s3:GetObject"],
            resources=[
                f"{bucket.bucket_arn}/bronze/*",
                f"{bucket.bucket_arn}/silver/*",
                f"{bucket.bucket_arn}/gold/*",
            ],
        ))
        # Athena needs ListBucket + GetBucketLocation for partition scans
        cli_user.add_to_policy(iam.PolicyStatement(
            actions=["s3:ListBucket", "s3:GetBucketLocation"],
            resources=[bucket.bucket_arn],
        ))
        # Athena results bucket
        cli_user.add_to_policy(iam.PolicyStatement(
            actions=["s3:PutObject", "s3:GetObject", "s3:ListBucket", "s3:GetBucketLocation"],
            resources=[athena_bucket.bucket_arn, f"{athena_bucket.bucket_arn}/*"],
        ))
        # Athena queries (scoped to health workgroup)
        cli_user.add_to_policy(iam.PolicyStatement(
            actions=[
                "athena:StartQueryExecution",
                "athena:GetQueryExecution",
                "athena:GetQueryResults",
                "athena:StopQueryExecution",
            ],
            resources=[f"arn:aws:athena:{self.region}:{self.account}:workgroup/health"],
        ))
        # Glue catalog (scoped to health database)
        cli_user.add_to_policy(iam.PolicyStatement(
            actions=["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:BatchCreatePartition"],
            resources=[
                f"arn:aws:glue:{self.region}:{self.account}:catalog",
                f"arn:aws:glue:{self.region}:{self.account}:database/health",
                f"arn:aws:glue:{self.region}:{self.account}:table/health/*",
            ],
        ))
        # build-gold command
        silver_to_gold.grant_invoke(cli_user)

        # ── Outputs ──────────────────────────────────────────────────────────
        cdk.CfnOutput(self, "DataBucket", value=bucket.bucket_name)
        cdk.CfnOutput(self, "AthenaBucket", value=athena_bucket.bucket_name)
        cdk.CfnOutput(self, "AthenaWorkgroup", value="health")
