"""
Serverless Data API — FastAPI on AWS Lambda via Mangum.

Provides REST endpoints for:
- Submitting async ETL jobs (POST /jobs)
- Checking job status (GET /jobs/{job_id})
- Retrieving results (GET /results/{job_id})
- Health check (GET /health)

Architecture: API Gateway → Lambda (FastAPI/Mangum) → DynamoDB (metadata) → SQS (job queue)
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI
from mangum import Mangum

from api.routers import jobs, results


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    yield


app = FastAPI(
    title="Serverless Data API",
    description="Async ETL job submission and result retrieval via Lambda + DynamoDB + SQS",
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(jobs.router, prefix="/jobs", tags=["jobs"])
app.include_router(results.router, prefix="/results", tags=["results"])


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "version": "1.0.0"}


# Mangum adapter — wraps FastAPI for API Gateway + Lambda
handler = Mangum(app, lifespan="off")
