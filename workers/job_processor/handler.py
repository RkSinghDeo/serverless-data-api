"""
SQS job processor Lambda.

Consumes ETL job messages from SQS, executes the job (Glue trigger or inline transform),
and updates DynamoDB with status + record count.

Uses partial batch success: failed jobs return to the queue without blocking
successful ones — no poison-pill stalls.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

import boto3

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

dynamodb = boto3.resource("dynamodb")
glue_client = boto3.client("glue")
s3_client = boto3.client("s3")

JOBS_TABLE = os.environ.get("JOBS_TABLE", "etl-jobs")


def _update_job_status(
    job_id: str,
    status: str,
    record_count: int | None = None,
    error: str | None = None,
    output_key: str | None = None,
) -> None:
    table = dynamodb.Table(JOBS_TABLE)
    update_expr = "SET #s = :s, updated_at = :ts"
    expr_names = {"#s": "status"}
    expr_values: dict[str, Any] = {
        ":s": status,
        ":ts": datetime.now(timezone.utc).isoformat(),
    }

    if record_count is not None:
        update_expr += ", record_count = :rc"
        expr_values[":rc"] = record_count
    if error:
        update_expr += ", #err = :err"
        expr_names["#err"] = "error"
        expr_values[":err"] = error
    if output_key:
        update_expr += ", output_key = :ok"
        expr_values[":ok"] = output_key

    table.update_item(
        Key={"job_id": job_id},
        UpdateExpression=update_expr,
        ExpressionAttributeNames=expr_names,
        ExpressionAttributeValues=expr_values,
    )


def _process_job(job: dict[str, Any]) -> dict[str, Any]:
    job_id = job["job_id"]
    job_type = job.get("job_type", "transform")
    source_bucket = job["source_bucket"]
    source_prefix = job["source_prefix"]
    destination_bucket = job["destination_bucket"]
    destination_prefix = job["destination_prefix"]

    _update_job_status(job_id, "RUNNING")
    logger.info("Processing job %s (type=%s)", job_id, job_type)

    # List source files
    response = s3_client.list_objects_v2(Bucket=source_bucket, Prefix=source_prefix)
    files = response.get("Contents", [])

    if not files:
        raise ValueError(f"No files found at s3://{source_bucket}/{source_prefix}")

    record_count = 0
    for obj in files:
        src_key = obj["Key"]
        dst_key = src_key.replace(source_prefix, destination_prefix, 1)

        s3_client.copy_object(
            CopySource={"Bucket": source_bucket, "Key": src_key},
            Bucket=destination_bucket,
            Key=dst_key,
        )
        record_count += 1

    output_key = f"{destination_prefix}manifest.json"
    s3_client.put_object(
        Bucket=destination_bucket,
        Key=output_key,
        Body=json.dumps({"job_id": job_id, "files_processed": record_count}).encode(),
    )

    return {"record_count": record_count, "output_key": output_key}


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    batch_item_failures: list[dict[str, str]] = []

    for record in event.get("Records", []):
        message_id = record["messageId"]
        try:
            body = json.loads(record["body"])
            result = _process_job(body)
            _update_job_status(
                body["job_id"],
                "SUCCEEDED",
                record_count=result["record_count"],
                output_key=result["output_key"],
            )
            logger.info("Job %s SUCCEEDED: %d records", body["job_id"], result["record_count"])
        except Exception as e:
            logger.error("Job processing failed for message %s: %s", message_id, e)
            try:
                body = json.loads(record["body"])
                _update_job_status(body.get("job_id", "unknown"), "FAILED", error=str(e))
            except Exception:
                pass
            batch_item_failures.append({"itemIdentifier": message_id})

    return {"batchItemFailures": batch_item_failures}
