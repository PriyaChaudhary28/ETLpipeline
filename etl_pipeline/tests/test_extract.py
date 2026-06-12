"""
tests/test_extract.py
=====================
Unit tests for tasks/extract.py.

Strategy:
  - requests.get is mocked — no real HTTP calls
  - boto3.client is mocked — no real S3 calls
  - object_exists is mocked to control the idempotency branch
  - All env vars are pre-set in conftest.py (project root)
"""

import json
from unittest.mock import MagicMock, patch

import pytest
import requests as req_lib

# ---------------------------------------------------------------------------
# Shared test fixtures
# ---------------------------------------------------------------------------

SAMPLE_POSTS = [
    {"userId": 1, "id": i, "title": f"Post title {i}", "body": f"Post body {i}"}
    for i in range(1, 11)   # 10 records
]


def _make_mock_response(records, status_code=200):
    """Build a mock requests.Response-like object."""
    mock_resp = MagicMock()
    mock_resp.status_code = status_code
    mock_resp.json.return_value = records
    mock_resp.raise_for_status.return_value = None
    return mock_resp


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestExtract:

    @patch('tasks.extract.object_exists', return_value=False)
    @patch('requests.get')
    def test_returns_list_of_records(self, mock_get, mock_exists):
        """extract() returns a non-empty list when the API responds normally."""
        from tasks.extract import extract

        # Page 1 returns 10 records (< page_size=100) → pagination stops
        mock_get.return_value = _make_mock_response(SAMPLE_POSTS)

        result = extract(execution_date='2024-01-15', run_id='run-001')

        assert isinstance(result, list)
        assert len(result) == len(SAMPLE_POSTS)

    @patch('tasks.extract.object_exists', return_value=False)
    @patch('requests.get')
    def test_returned_records_have_expected_keys(self, mock_get, mock_exists):
        """Each record returned by extract() must have the four source fields."""
        from tasks.extract import extract

        mock_get.return_value = _make_mock_response(SAMPLE_POSTS)

        result = extract(execution_date='2024-01-15', run_id='run-002')

        assert len(result) > 0
        record = result[0]
        for key in ('userId', 'id', 'title', 'body'):
            assert key in record, f"Key '{key}' missing from extracted record"

    @patch('tasks.extract.object_exists', return_value=False)
    @patch('requests.get')
    def test_pagination_accumulates_records(self, mock_get, mock_exists):
        """extract() accumulates records across multiple pages."""
        from tasks.extract import extract

        # Simulate a 100-record page 1, a 50-record page 2 (triggers stop), empty page 3
        page1 = [{"userId": 1, "id": i, "title": f"t{i}", "body": f"b{i}"} for i in range(1, 101)]
        page2 = [{"userId": 1, "id": i, "title": f"t{i}", "body": f"b{i}"} for i in range(101, 151)]

        mock_get.side_effect = [
            _make_mock_response(page1),
            _make_mock_response(page2),   # < 100 records → stop
        ]

        result = extract(execution_date='2024-01-15', run_id='run-003')

        assert len(result) == 150

    @patch('tasks.extract.object_exists', return_value=False)
    @patch('requests.get')
    def test_http_error_propagates(self, mock_get, mock_exists):
        """HTTP 4xx/5xx errors raised by raise_for_status() propagate out."""
        from tasks.extract import extract

        mock_resp = MagicMock()
        mock_resp.raise_for_status.side_effect = req_lib.HTTPError("500 Server Error")
        mock_get.return_value = mock_resp

        with pytest.raises(req_lib.HTTPError):
            extract(execution_date='2024-01-15', run_id='run-004')

    @patch('tasks.extract.object_exists', return_value=True)
    @patch('boto3.client')
    def test_idempotent_skips_api_and_returns_s3_data(self, mock_boto_client, mock_exists):
        """When raw file already exists in S3, the API is NOT called; cached data is returned."""
        from tasks.extract import extract

        mock_s3 = MagicMock()
        mock_boto_client.return_value = mock_s3
        mock_body = MagicMock()
        mock_body.read.return_value = json.dumps(SAMPLE_POSTS).encode('utf-8')
        mock_s3.get_object.return_value = {'Body': mock_body}

        result = extract(execution_date='2024-01-15', run_id='run-005')

        assert isinstance(result, list)
        assert len(result) == len(SAMPLE_POSTS)
        # get_object must have been called (data came from S3, not the API)
        mock_s3.get_object.assert_called_once()

    @patch('tasks.extract.object_exists', return_value=False)
    @patch('requests.get')
    def test_auto_generates_run_id_when_omitted(self, mock_get, mock_exists):
        """extract() works fine without an explicit run_id."""
        from tasks.extract import extract

        mock_get.return_value = _make_mock_response(SAMPLE_POSTS)
        result = extract(execution_date='2024-01-15')   # no run_id

        assert isinstance(result, list)
