"""The SQS worker: copy, manifest, status updates and partial batch failure."""

from __future__ import annotations

import json

from fastapi.testclient import TestClient

from api.main import app
from tests.conftest import sqs_record
from workers.job_processor.handler import handler

JOB = {
    "job_id": "j1",
    "job_type": "transform",
    "source_bucket": "raw-bucket",
    "source_prefix": "raw/2025/01/01/",
    "destination_bucket": "silver-bucket",
    "destination_prefix": "silver/2025/01/01/",
}


def _seed(aws, keys):
    for key in keys:
        aws.s3.objects[("raw-bucket", key)] = key.encode()


def test_copies_files_and_writes_manifest(aws):
    _seed(aws, ["raw/2025/01/01/a.parquet", "raw/2025/01/01/b.parquet", "raw/2025/01/02/c.parquet"])
    aws.table.put_item(Item={**JOB, "status": "PENDING"})

    out = handler({"Records": [sqs_record(json.dumps(JOB))]}, None)

    assert out == {"batchItemFailures": []}
    assert ("silver-bucket", "silver/2025/01/01/a.parquet") in aws.s3.objects
    assert ("silver-bucket", "silver/2025/01/01/b.parquet") in aws.s3.objects
    # a different day under the same bucket is not part of the prefix
    assert not any(k.endswith("c.parquet") for b, k in aws.s3.objects if b == "silver-bucket")

    manifest = json.loads(aws.s3.objects[("silver-bucket", "silver/2025/01/01/manifest.json")])
    assert manifest == {"job_id": "j1", "files_processed": 2}

    item = aws.table.items["j1"]
    assert item["status"] == "SUCCEEDED"
    # record_count is the number of files copied, not rows
    assert item["record_count"] == 2
    assert item["output_key"] == "silver/2025/01/01/manifest.json"


def test_empty_prefix_marks_job_failed_and_returns_it(aws):
    aws.table.put_item(Item={**JOB, "status": "PENDING"})

    out = handler({"Records": [sqs_record(json.dumps(JOB), "msg-9")]}, None)

    assert out == {"batchItemFailures": [{"itemIdentifier": "msg-9"}]}
    assert aws.table.items["j1"]["status"] == "FAILED"
    assert "No files found" in aws.table.items["j1"]["error"]


def test_one_bad_message_does_not_fail_the_batch(aws):
    _seed(aws, ["raw/2025/01/01/a.parquet"])
    good_2 = {**JOB, "job_id": "j2"}
    records = [
        sqs_record(json.dumps(JOB), "msg-1"),
        sqs_record("{not json", "msg-2"),
        sqs_record(json.dumps(good_2), "msg-3"),
    ]

    out = handler({"Records": records}, None)

    # only the unparseable message goes back to the queue
    assert out == {"batchItemFailures": [{"itemIdentifier": "msg-2"}]}
    assert aws.table.items["j1"]["status"] == "SUCCEEDED"
    assert aws.table.items["j2"]["status"] == "SUCCEEDED"


def test_submit_process_download_round_trip(aws):
    """The message the API queues is exactly what the worker can run."""
    _seed(aws, ["raw/2025/01/01/a.parquet"])
    client = TestClient(app)
    payload = {k: v for k, v in JOB.items() if k != "job_id"}

    job_id = client.post("/jobs/", json=payload).json()["job_id"]
    assert client.get(f"/results/{job_id}").status_code == 409

    queued = aws.sqs.sent[0]["MessageBody"]
    assert handler({"Records": [sqs_record(queued)]}, None) == {"batchItemFailures": []}

    assert client.get(f"/jobs/{job_id}").json()["status"] == "SUCCEEDED"
    r = client.get(f"/results/{job_id}")
    assert r.status_code == 200
    assert r.json()["output_key"] == "silver/2025/01/01/manifest.json"
