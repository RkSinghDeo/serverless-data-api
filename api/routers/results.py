from __future__ import annotations

import os

import boto3
from fastapi import APIRouter, HTTPException

router = APIRouter()

dynamodb = boto3.resource("dynamodb")
s3_client = boto3.client("s3")

JOBS_TABLE = os.environ.get("JOBS_TABLE", "etl-jobs")
PRESIGNED_URL_TTL = int(os.environ.get("PRESIGNED_URL_TTL_SECONDS", "3600"))


@router.get("/{job_id}")
async def get_results(job_id: str) -> dict:
    """
    Returns a pre-signed S3 URL to download job results.
    Only available when job status is SUCCEEDED.
    """
    table = dynamodb.Table(JOBS_TABLE)
    response = table.get_item(Key={"job_id": job_id})
    item = response.get("Item")

    if not item:
        raise HTTPException(status_code=404, detail=f"Job {job_id} not found")

    if item["status"] != "SUCCEEDED":
        raise HTTPException(
            status_code=409,
            detail=f"Job {job_id} is not complete (status: {item['status']})",
        )

    output_key = item.get("output_key")
    output_bucket = item.get("destination_bucket")

    if not output_key or not output_bucket:
        raise HTTPException(status_code=500, detail="Output location not recorded for this job")

    presigned_url = s3_client.generate_presigned_url(
        "get_object",
        Params={"Bucket": output_bucket, "Key": output_key},
        ExpiresIn=PRESIGNED_URL_TTL,
    )

    return {
        "job_id": job_id,
        "status": "SUCCEEDED",
        "record_count": item.get("record_count"),
        "output_bucket": output_bucket,
        "output_key": output_key,
        "download_url": presigned_url,
        "download_url_expires_in_seconds": PRESIGNED_URL_TTL,
    }
