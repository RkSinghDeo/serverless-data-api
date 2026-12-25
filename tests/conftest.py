"""Shared fakes for DynamoDB, SQS and S3.

The routers and the worker create their boto3 clients at import time, so the
tests need a region set before anything is imported, then swap each module's
client for one of these fakes. Nothing here talks to AWS.
"""

from __future__ import annotations

import os
import re
from typing import Any

import pytest

os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


class FakeTable:
    """Just enough of a DynamoDB Table resource for this API."""

    def __init__(self) -> None:
        self.items: dict[str, dict[str, Any]] = {}

    def put_item(self, Item: dict[str, Any]) -> None:
        self.items[Item["job_id"]] = dict(Item)

    def get_item(self, Key: dict[str, str]) -> dict[str, Any]:
        item = self.items.get(Key["job_id"])
        return {"Item": dict(item)} if item else {}

    def update_item(
        self,
        Key: dict[str, str],
        UpdateExpression: str,
        ExpressionAttributeNames: dict[str, str],
        ExpressionAttributeValues: dict[str, Any],
    ) -> None:
        # Only handles "SET a = :x, #b = :y", which is all the worker writes.
        assert UpdateExpression.startswith("SET ")
        item = self.items.setdefault(Key["job_id"], {"job_id": Key["job_id"]})
        for part in UpdateExpression[4:].split(","):
            name, value = (s.strip() for s in part.split("="))
            name = ExpressionAttributeNames.get(name, name)
            item[name] = ExpressionAttributeValues[value]


class FakeDynamo:
    def __init__(self) -> None:
        self.tables: dict[str, FakeTable] = {}

    def Table(self, name: str) -> FakeTable:
        return self.tables.setdefault(name, FakeTable())


class FakeSqs:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    def send_message(self, **kwargs: Any) -> dict[str, str]:
        self.sent.append(kwargs)
        return {"MessageId": f"m-{len(self.sent)}"}


class FakeS3:
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.presign_calls: list[dict[str, Any]] = []

    def list_objects_v2(self, Bucket: str, Prefix: str) -> dict[str, Any]:
        keys = sorted(k for b, k in self.objects if b == Bucket and k.startswith(Prefix))
        return {"Contents": [{"Key": k} for k in keys]} if keys else {}

    def copy_object(self, CopySource: dict[str, str], Bucket: str, Key: str) -> None:
        self.objects[(Bucket, Key)] = self.objects[(CopySource["Bucket"], CopySource["Key"])]

    def put_object(self, Bucket: str, Key: str, Body: bytes) -> None:
        self.objects[(Bucket, Key)] = Body

    def generate_presigned_url(self, method: str, Params: dict[str, str], ExpiresIn: int) -> str:
        self.presign_calls.append({"method": method, "ExpiresIn": ExpiresIn, **Params})
        return f"https://{Params['Bucket']}.s3.amazonaws.com/{Params['Key']}?X-Amz-Expires={ExpiresIn}"


@pytest.fixture
def aws(monkeypatch):
    """Point the routers and the worker at one shared set of fakes."""
    from api.routers import jobs, results
    from workers.job_processor import handler as worker

    dynamo, sqs, s3 = FakeDynamo(), FakeSqs(), FakeS3()
    for module in (jobs, results, worker):
        monkeypatch.setattr(module, "dynamodb", dynamo)
    monkeypatch.setattr(jobs, "sqs", sqs)
    monkeypatch.setattr(jobs, "JOB_QUEUE_URL", "https://sqs.us-east-1.amazonaws.com/000000000000/etl-jobs.fifo")
    monkeypatch.setattr(results, "s3_client", s3)
    monkeypatch.setattr(worker, "s3_client", s3)

    class Fakes:
        pass

    fakes = Fakes()
    fakes.dynamo, fakes.sqs, fakes.s3 = dynamo, sqs, s3
    fakes.table = dynamo.Table("etl-jobs")
    return fakes


def sqs_record(body: str, message_id: str = "msg-1") -> dict[str, Any]:
    return {"messageId": message_id, "body": body}


_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")


def is_uuid4(value: str) -> bool:
    return bool(_UUID.match(value))
