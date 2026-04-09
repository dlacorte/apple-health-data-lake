#!/usr/bin/env python3
import aws_cdk as cdk
from stacks.health_lake_stack import HealthLakeStack

app = cdk.App()
HealthLakeStack(app, "HealthLakeStack",
    env=cdk.Environment(
        account=app.node.try_get_context("account"),
        region=app.node.try_get_context("region") or "eu-central-1",
    ),
)
app.synth()
