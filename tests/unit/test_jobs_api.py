"""POST /jobs/ and GET /jobs/{id} against fake DynamoDB and SQS."""

from __future__ import annotations

import json

import pytest
from fastapi.testclient import TestClient

from api.main import app
from tests.conftest import is_uuid4

PAYLOAD = {
    "job_type": "transform",
    "source_bucket": "raw-bucket",
    "source_prefix": "raw/2025/01/01/",
    "destination_bucket": "silver-bucket",
    "destination_prefix": "silver/2025/01/01/",
    "parameters": {"format": "parquet"},
}


@pytest.fixture
def client(aws):
    return TestClient(app)


def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


def test_submit_returns_202_and_stores_pending_job(client, aws):
    r = client.post("/jobs/", json=PAYLOAD)

    assert r.status_code == 202
    body = r.json()
    assert body["status"] == "PENDING"
    assert is_uuid4(body["job_id"])

    stored = aws.table.items[body["job_id"]]
    assert stored["status"] == "PENDING"
    assert stored["source_prefix"] == "raw/2025/01/01/"
    # DynamoDB gets parameters as a JSON string, not a nested map
    assert json.loads(stored["parameters"]) == {"format": "parquet"}
    assert stored["created_at"] == stored["updated_at"]


def test_submit_queues_fifo_message_grouped_by_job_type(client, aws):
    job_id = client.post("/jobs/", json=PAYLOAD).json()["job_id"]

    assert len(aws.sqs.sent) == 1
    msg = aws.sqs.sent[0]
    assert msg["MessageGroupId"] == "transform"
    # job_id as the dedup id means a retried send of the same job is dropped
    assert msg["MessageDeduplicationId"] == job_id
    assert json.loads(msg["MessageBody"])["job_id"] == job_id


def test_submit_skips_queue_when_no_queue_url(client, aws, monkeypatch):
    from api.routers import jobs

    monkeypatch.setattr(jobs, "JOB_QUEUE_URL", "")
    r = client.post("/jobs/", json=PAYLOAD)

    assert r.status_code == 202
    assert aws.sqs.sent == []
    assert len(aws.table.items) == 1


@pytest.mark.parametrize("missing", ["job_type", "source_bucket", "destination_prefix"])
def test_submit_rejects_missing_field(client, aws, missing):
    payload = {k: v for k, v in PAYLOAD.items() if k != missing}
    r = client.post("/jobs/", json=payload)

    assert r.status_code == 422
    assert aws.table.items == {}
    assert aws.sqs.sent == []


def test_parameters_default_to_empty(client, aws):
    payload = {k: v for k, v in PAYLOAD.items() if k != "parameters"}
    job_id = client.post("/jobs/", json=payload).json()["job_id"]
    assert aws.table.items[job_id]["parameters"] == "{}"


def test_get_unknown_job_is_404(client):
    r = client.get("/jobs/does-not-exist")
    assert r.status_code == 404


def test_get_job_returns_status_fields(client, aws):
    job_id = client.post("/jobs/", json=PAYLOAD).json()["job_id"]
    r = client.get(f"/jobs/{job_id}")

    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "PENDING"
    assert body["error"] is None
    assert body["record_count"] is None
    # bucket names and parameters stay server side
    assert "source_bucket" not in body
