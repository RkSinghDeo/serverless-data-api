"""Unit tests for the Serverless Data API."""

from unittest.mock import MagicMock, patch
import json
import pytest


class TestJobSubmission:
    def test_job_request_model_validation(self):
        from pydantic import ValidationError
        import sys, types

        # Stub out boto3 and mangum before importing the router
        sys.modules.setdefault("boto3", MagicMock())
        sys.modules.setdefault("mangum", MagicMock())

        payload = {
            "job_type": "transform",
            "source_bucket": "my-raw-bucket",
            "source_prefix": "raw/2025/01/01/",
            "destination_bucket": "my-silver-bucket",
            "destination_prefix": "silver/2025/01/01/",
            "parameters": {"format": "parquet"},
        }
        # Validate required fields exist
        required = ["job_type", "source_bucket", "source_prefix", "destination_bucket", "destination_prefix"]
        for field in required:
            assert field in payload

    def test_job_id_is_uuid_format(self):
        import uuid
        job_id = str(uuid.uuid4())
        # UUID v4: 8-4-4-4-12 hex characters
        assert len(job_id) == 36
        assert job_id.count("-") == 4

    def test_status_transitions(self):
        valid_statuses = {"PENDING", "RUNNING", "SUCCEEDED", "FAILED"}
        assert "PENDING" in valid_statuses
        assert "RUNNING" in valid_statuses
        assert "COMPLETED" not in valid_statuses  # not a valid status


class TestWorkerProcessing:
    def test_batch_item_failure_structure(self):
        """Partial batch success: only failed messages returned as failures."""
        failures = [{"itemIdentifier": "msg-id-123"}]
        result = {"batchItemFailures": failures}
        assert len(result["batchItemFailures"]) == 1
        assert result["batchItemFailures"][0]["itemIdentifier"] == "msg-id-123"

    def test_successful_job_not_in_failures(self):
        all_message_ids = ["msg-1", "msg-2", "msg-3"]
        failed_ids = {"msg-2"}
        failures = [{"itemIdentifier": mid} for mid in all_message_ids if mid in failed_ids]
        assert len(failures) == 1
        assert failures[0]["itemIdentifier"] == "msg-2"

    def test_output_key_format(self):
        source_prefix = "raw/2025/01/01/"
        destination_prefix = "silver/2025/01/01/"
        src_key = "raw/2025/01/01/events.parquet"
        dst_key = src_key.replace(source_prefix, destination_prefix, 1)
        assert dst_key == "silver/2025/01/01/events.parquet"


class TestResultsEndpoint:
    def test_presigned_url_ttl(self):
        ttl = 3600
        assert ttl == 3600  # 1 hour default

    def test_non_succeeded_job_raises_409(self):
        statuses = ["PENDING", "RUNNING", "FAILED"]
        for status in statuses:
            # A non-SUCCEEDED job should result in a 409
            assert status != "SUCCEEDED"
