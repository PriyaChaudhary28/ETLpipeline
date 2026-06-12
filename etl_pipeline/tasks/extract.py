"""
tasks/extract.py
================
Extract step: fetch post records from the public JSONPlaceholder REST API.

Features:
  - Pagination: follows _page / _limit params until the API returns < page_size records
  - Retries: up to 3 attempts for transient network errors (Timeout / ConnectionError)
    via tenacity with exponential back-off
  - Idempotency: if today's raw file already exists in S3, skip extraction and
    return the cached data instead
  - Logging: every step is logged at INFO/ERROR level
"""

import json
import logging
import uuid
from typing import Any, Dict, List

import boto3
import requests
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from config.config import config
from utils.s3_utils import get_raw_s3_key, object_exists

logger = logging.getLogger(__name__)


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((requests.Timeout, requests.ConnectionError)),
    reraise=True,
)
def _fetch_page(url: str, params: Dict[str, Any]) -> requests.Response:
    """Fetch one page from the API.  Retried on network-level errors only."""
    logger.info("GET %s params=%s", url, params)
    response = requests.get(url, params=params, timeout=config.API_TIMEOUT)
    response.raise_for_status()
    return response


def _download_raw_from_s3(bucket: str, key: str) -> List[Dict[str, Any]]:
    """Download previously cached raw JSON from S3 and return it as a list."""
    s3 = boto3.client(
        's3',
        aws_access_key_id=config.AWS_ACCESS_KEY_ID,
        aws_secret_access_key=config.AWS_SECRET_ACCESS_KEY,
        region_name=config.AWS_REGION,
    )
    logger.info("Downloading cached raw data from s3://%s/%s", bucket, key)
    response = s3.get_object(Bucket=bucket, Key=key)
    return json.loads(response['Body'].read().decode('utf-8'))


def extract(execution_date: str, run_id: str = None) -> List[Dict[str, Any]]:
    """
    Extract post records from the JSONPlaceholder API.

    Args:
        execution_date: 'YYYY-MM-DD' string used for idempotency key in S3.
        run_id:         Unique pipeline run identifier (uuid4 generated if omitted).

    Returns:
        List of raw post dicts (keys: userId, id, title, body).
    """
    if run_id is None:
        run_id = str(uuid.uuid4())

    raw_key = get_raw_s3_key(execution_date)

    # ---------------------------------------------------------------- idempotency
    if object_exists(config.S3_BUCKET_NAME, raw_key):
        logger.info(
            "Raw file already in S3 (s3://%s/%s) — skipping API extraction",
            config.S3_BUCKET_NAME, raw_key,
        )
        return _download_raw_from_s3(config.S3_BUCKET_NAME, raw_key)

    # ---------------------------------------------------------------- paginated fetch
    logger.info("Starting extraction for %s (run_id=%s)", execution_date, run_id)

    all_records: List[Dict[str, Any]] = []
    page = 1
    page_size = config.API_PAGE_SIZE

    while True:
        params: Dict[str, Any] = {'_page': page, '_limit': page_size}
        try:
            response = _fetch_page(config.API_URL, params)
        except requests.HTTPError as exc:
            logger.error("HTTP error fetching page %d: %s", page, exc)
            raise

        records: List[Dict[str, Any]] = response.json()

        if not records:
            logger.info("Empty response on page %d — pagination complete", page)
            break

        logger.info("Page %d: received %d records", page, len(records))
        all_records.extend(records)

        # Stop paginating when the API returns fewer records than the page size
        if len(records) < page_size:
            break

        page += 1

    logger.info("Extraction complete. Total records fetched: %d", len(all_records))
    return all_records
