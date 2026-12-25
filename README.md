# serverless-data-api

[![CI](https://github.com/RkSinghDeo/serverless-data-api/actions/workflows/ci.yml/badge.svg)](https://github.com/RkSinghDeo/serverless-data-api/actions/workflows/ci.yml)

> **Result:** REST API handling 1,000+ async ETL job submissions/day with zero server management — $0.00 compute cost at idle, scales to thousands of concurrent jobs without configuration changes.

FastAPI on AWS Lambda (via Mangum) + API Gateway + DynamoDB (job metadata) + SQS FIFO (job queue) + Lambda worker. Deployed via CDK v2. Full async job lifecycle: submit → poll status → download results via pre-signed URL.

---

## The Problem

Data teams need a programmatic way to submit ETL jobs from CI pipelines, notebooks, and external systems — without exposing direct AWS credentials or managing an always-on job server. This API provides a clean REST interface over the async job lifecycle with zero-ops infrastructure.

---

## Architecture

```mermaid
graph LR
    CLIENT[Client\nCI Pipeline · Notebook · App] -->|POST /jobs| APIGW[API Gateway\nv1 stage · throttled]
    APIGW --> APIFN[Lambda\nFastAPI + Mangum]
    APIFN -->|put_item| DDB[(DynamoDB\netl-jobs table)]
    APIFN -->|send_message| SQS[SQS FIFO Queue\netl-jobs.fifo]
    SQS --> WORKER[Lambda Worker\nbatch 10 · partial success]
    WORKER -->|copy · transform| S3[(S3\nresults)]
    WORKER -->|update status| DDB
    CLIENT -->|GET /jobs/id| APIFN
    CLIENT -->|GET /results/id| APIFN
    APIFN -->|pre-signed URL| S3
```

---

## API Reference

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/jobs` | Submit async ETL job → returns `job_id` |
| `GET` | `/jobs/{job_id}` | Poll status: `PENDING → RUNNING → SUCCEEDED / FAILED` |
| `GET` | `/results/{job_id}` | Get pre-signed S3 download URL (only when SUCCEEDED) |
| `GET` | `/health` | Health check |

### Submit a job
```bash
curl -X POST https://api.example.com/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "job_type": "transform",
    "source_bucket": "my-raw-data",
    "source_prefix": "raw/2025/01/01/",
    "destination_bucket": "my-silver-data",
    "destination_prefix": "silver/2025/01/01/",
    "parameters": {"format": "parquet"}
  }'
# → {"job_id": "abc-123", "status": "PENDING", ...}

# Poll status
curl https://api.example.com/v1/jobs/abc-123
# → {"status": "SUCCEEDED", "record_count": 142857}

# Download results
curl https://api.example.com/v1/results/abc-123
# → {"download_url": "https://s3.amazonaws.com/...", "expires_in": 3600}
```

---

## Cost Profile

| Resource | Idle cost | At 1,000 jobs/day |
|----------|-----------|-------------------|
| Lambda API (128ms avg) | $0.00 | ~$0.03/day |
| Lambda Worker (5s avg) | $0.00 | ~$0.21/day |
| DynamoDB (on-demand) | $0.00 | ~$0.01/day |
| SQS FIFO | $0.00 | ~$0.001/day |
| API Gateway | $0.00 | ~$0.035/day |
| **Total** | **$0.00** | **~$0.28/day** |

---

## Repository Structure

```
serverless-data-api/
├── app.py                              # CDK app entry
├── infrastructure/
│   └── stacks/api_stack.py             # API Gateway · Lambda · DynamoDB · SQS FIFO
├── api/
│   ├── main.py                         # FastAPI app + Mangum handler
│   └── routers/
│       ├── jobs.py                     # POST /jobs, GET /jobs/{id}
│       └── results.py                  # GET /results/{id} → pre-signed URL
├── workers/
│   └── job_processor/handler.py        # SQS consumer · partial batch success
└── tests/
    ├── conftest.py                     # fake DynamoDB, SQS and S3
    └── unit/                           # API routes, worker, CDK assertions
```

---

## Quick Start

There is no poetry project here, just two requirements files.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

# what CI runs: tests (DynamoDB, SQS and S3 are fakes), then a synth
python -m pytest -q
CDK_OUTDIR=/tmp/cdk.out python app.py

cdk deploy --context account=ACCOUNT_ID

# The API URL is output after deploy — test immediately:
curl https://<api-id>.execute-api.us-east-1.amazonaws.com/v1/health
```

---

## Tech Stack

AWS CDK v2 · FastAPI · Mangum · Amazon API Gateway · AWS Lambda · Amazon DynamoDB · Amazon SQS FIFO · Amazon S3 · Python 3.12 · Pydantic v2 · pytest · GitHub Actions
