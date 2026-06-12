"""
utils/s3_utils.py
=================
boto3 S3 helpers used by the extract and load tasks.
All credentials are read from config (which reads from env vars).
boto3 is configured with adaptive retry (exponential backoff up to 5 attempts).
"""

import logging
from typing import Optional

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from config.config import config

logger = logging.getLogger(__name__)

# Adaptive retry gives exponential back-off automatically; max 5 total attempts.
_RETRY_CONFIG = BotoConfig(
    retries={
        'max_attempts': 5,
        'mode': 'adaptive',
    }
)


def _get_client():
    """Create an authenticated boto3 S3 client."""
    return boto3.client(
        's3',
        aws_access_key_id=config.AWS_ACCESS_KEY_ID,
        aws_secret_access_key=config.AWS_SECRET_ACCESS_KEY,
        region_name=config.AWS_REGION,
        config=_RETRY_CONFIG,
    )


def object_exists(bucket: str, key: str) -> bool:
    """Return True if the S3 object exists (HEAD request only — no data transfer)."""
    client = _get_client()
    try:
        client.head_object(Bucket=bucket, Key=key)
        logger.info("S3 object exists: s3://%s/%s", bucket, key)
        return True
    except ClientError as exc:
        error_code = exc.response['Error']['Code']
        if error_code in ('404', 'NoSuchKey'):
            return False
        logger.error("Unexpected S3 error checking s3://%s/%s: %s", bucket, key, exc)
        raise


def get_raw_s3_key(execution_date: str) -> str:
    """Return the S3 key for today's raw JSON archive.

    Path pattern: raw/{YYYY}/{MM}/{DD}/posts.json
    """
    yyyy, mm, dd = execution_date.split('-')
    return f"raw/{yyyy}/{mm}/{dd}/posts.json"


def get_processed_s3_key(execution_date: str, run_id: str) -> str:
    """Return the S3 key for the processed Parquet file.

    Path pattern: data/{YYYY}/{MM}/{DD}/{run_id}.parquet
    """
    yyyy, mm, dd = execution_date.split('-')
    return f"data/{yyyy}/{mm}/{dd}/{run_id}.parquet"


def upload_file(local_path: str, bucket: str, key: str) -> str:
    """Upload a local file to S3 (idempotent — skips if already present).

    Returns:
        Full S3 URI: s3://{bucket}/{key}
    """
    if object_exists(bucket, key):
        logger.info("Skipping upload — file already exists at s3://%s/%s", bucket, key)
        return f"s3://{bucket}/{key}"

    client = _get_client()
    logger.info("Uploading %s → s3://%s/%s", local_path, bucket, key)
    client.upload_file(local_path, bucket, key)
    uri = f"s3://{bucket}/{key}"
    logger.info("Upload complete: %s", uri)
    return uri


def upload_bytes(data: bytes, bucket: str, key: str, content_type: str = 'application/octet-stream') -> str:
    """Upload raw bytes directly to S3.

    Returns:
        Full S3 URI: s3://{bucket}/{key}
    """
    client = _get_client()
    logger.info("Uploading bytes (%d bytes) → s3://%s/%s", len(data), bucket, key)
    client.put_object(Body=data, Bucket=bucket, Key=key, ContentType=content_type)
    uri = f"s3://{bucket}/{key}"
    logger.info("Upload complete: %s", uri)
    return uri
