#!/usr/bin/env python3
import aws_cdk as cdk
from infrastructure.stacks.api_stack import ApiStack

app = cdk.App()

env = cdk.Environment(
    account=app.node.try_get_context("account"),
    region=app.node.try_get_context("region") or "us-east-1",
)

ApiStack(app, "ServerlessDataApiStack", env=env)
app.synth()
