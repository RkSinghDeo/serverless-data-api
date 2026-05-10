from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timezone
from typing import Any

import boto3
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter()

dynamodb = boto3.resource("dynamodb")
sqs = boto3.client("sqs")

JOBS_TABLE = os.environ.get("JOBS_TABLE", "etl-jobs")
JOB_QUEUE_URL = os.environ.get("JOB_QUEUE_URL", "")


class JobRequest(BaseModel):
    job_type: str = Field(..., description="Type of ETL job: 'transform', 'aggregate', 'export'")
    source_bucket: str = Field(..., description="S3 bucket containing source data")
    source_prefix: str = Field(..., description="S3 prefix (folder) of source data")
    destination_bucket: str = Field(..., description="S3 bucket for output")
    destination_prefix: str = Field(..., description="S3 prefix for output")
    parameters: dict[str, Any] = Field(default_factory=dict, description="Job-specific parameters")


class JobResponse(BaseModel):
    job_id: str
    status: str
    created_at: str
    job_type: str


@router.post("/", response_model=JobResponse, status_code=202)
async def submit_job(request: JobRequest) -> JobResponse:
    """Submit an async ETL job. Returns immediately with a job_id to poll for status."""
    job_id = str(uuid.uuid4())
    created_at = datetime.now(timezone.utc).isoformat()

    item = {
        "job_id": job_id,
        "status": "PENDING",
        "job_type": request.job_type,
        "source_bucket": request.source_bucket,
        "source_prefix": request.source_prefix,
        "destination_bucket": request.destination_bucket,
        "destination_prefix": request.destination_prefix,
        "parameters": json.dumps(request.parameters),
        "created_at": created_at,
        "updated_at": created_at,
    }

    table = dynamodb.Table(JOBS_TABLE)
    table.put_item(Item=item)

    if JOB_QUEUE_URL:
        sqs.send_message(
            QueueUrl=JOB_QUEUE_URL,
            MessageBody=json.dumps({"job_id": job_id, **item}),
            MessageGroupId=request.job_type,
            MessageDeduplicationId=job_id,
        )

    return JobResponse(
        job_id=job_id,
        status="PENDING",
        created_at=created_at,
        job_type=request.job_type,
    )


@router.get("/{job_id}", response_model=dict)
async def get_job_status(job_id: str) -> dict:
    """Poll for job status. Status transitions: PENDING → RUNNING → SUCCEEDED / FAILED."""
    table = dynamodb.Table(JOBS_TABLE)
    response = table.get_item(Key={"job_id": job_id})
    item = response.get("Item")

    if not item:
        raise HTTPException(status_code=404, detail=f"Job {job_id} not found")

    return {
        "job_id": item["job_id"],
        "status": item["status"],
        "job_type": item["job_type"],
        "created_at": item["created_at"],
        "updated_at": item["updated_at"],
        "error": item.get("error"),
        "record_count": item.get("record_count"),
    }
