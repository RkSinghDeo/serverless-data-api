"""CDK assertions on the synthesized stack. Synth only, nothing is deployed."""

from __future__ import annotations

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from infrastructure.stacks.api_stack import ApiStack


@pytest.fixture(scope="module")
def template():
    app = cdk.App()
    stack = ApiStack(app, "TestStack", env=cdk.Environment(region="us-east-1"))
    return Template.from_stack(stack)


def test_jobs_table_is_on_demand_and_retained(template):
    template.has_resource("AWS::DynamoDB::Table", {
        "Properties": Match.object_like({
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{"AttributeName": "job_id", "KeyType": "HASH"}],
        }),
        "DeletionPolicy": "Retain",
    })


def test_queue_is_fifo(template):
    template.has_resource_properties("AWS::SQS::Queue", {
        "FifoQueue": True,
        "QueueName": "etl-jobs.fifo",
    })


def test_worker_reports_partial_batch_failures(template):
    template.has_resource_properties("AWS::Lambda::EventSourceMapping", {
        "BatchSize": 10,
        "FunctionResponseTypes": ["ReportBatchItemFailures"],
    })


def test_worker_timeout_fits_inside_queue_visibility(template):
    # If the worker can run longer than the visibility timeout, SQS hands the
    # same job to a second worker while the first is still copying.
    queue = next(iter(template.find_resources("AWS::SQS::Queue").values()))
    fns = template.find_resources("AWS::Lambda::Function")
    worker = next(f for f in fns.values() if f["Properties"]["Handler"].startswith("workers."))
    assert worker["Properties"]["Timeout"] <= queue["Properties"]["VisibilityTimeout"]


def test_stage_is_v1_and_throttled(template):
    template.has_resource_properties("AWS::ApiGateway::Stage", {
        "StageName": "v1",
        "MethodSettings": Match.array_with([
            Match.object_like({"ThrottlingRateLimit": 100, "ThrottlingBurstLimit": 200}),
        ]),
    })


def test_lambda_asset_has_only_function_code(tmp_path):
    app = cdk.App(outdir=str(tmp_path))
    ApiStack(app, "AssetStack", env=cdk.Environment(region="us-east-1"))
    app.synth()

    assets = [p for p in tmp_path.iterdir() if p.name.startswith("asset.")]
    # both functions share the same source, so CDK stages it once
    assert len(assets) == 1
    staged = {p.relative_to(assets[0]).as_posix() for p in assets[0].rglob("*")}

    assert "api/main.py" in staged
    assert "workers/job_processor/handler.py" in staged
    for unwanted in ("cdk.out", ".git", "tests", "infrastructure", "app.py", "README.md"):
        assert not any(f == unwanted or f.startswith(unwanted + "/") for f in staged), unwanted
