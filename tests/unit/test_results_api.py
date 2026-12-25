"""GET /results/{id}: only a SUCCEEDED job with a recorded output gets a link."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from api.main import app


@pytest.fixture
def client(aws):
    return TestClient(app)


def _job(aws, status, **extra):
    item = {"job_id": "j1", "status": status, "job_type": "transform",
            "destination_bucket": "silver-bucket", **extra}
    aws.table.put_item(Item=item)


def test_unknown_job_is_404(client):
    assert client.get("/results/nope").status_code == 404


@pytest.mark.parametrize("status", ["PENDING", "RUNNING", "FAILED"])
def test_unfinished_job_is_409(client, aws, status):
    _job(aws, status, output_key="silver/manifest.json")
    r = client.get("/results/j1")

    assert r.status_code == 409
    assert status in r.json()["detail"]
    assert aws.s3.presign_calls == []


def test_succeeded_job_without_output_key_is_500(client, aws):
    _job(aws, "SUCCEEDED")
    assert client.get("/results/j1").status_code == 500


def test_succeeded_job_gets_presigned_get_url(client, aws):
    _job(aws, "SUCCEEDED", output_key="silver/manifest.json", record_count=3)
    r = client.get("/results/j1")

    assert r.status_code == 200
    body = r.json()
    assert body["download_url"].startswith("https://silver-bucket.s3.amazonaws.com/silver/manifest.json")
    assert body["download_url_expires_in_seconds"] == 3600
    assert aws.s3.presign_calls == [
        {"method": "get_object", "ExpiresIn": 3600, "Bucket": "silver-bucket", "Key": "silver/manifest.json"}
    ]
