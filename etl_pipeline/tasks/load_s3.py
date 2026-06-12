"""
tasks/load_s3.py
================
Load step — S3: upload extracted raw JSON and transformed Parquet to S3.

Two functions:
  - load_raw_to_s3()     → archives the raw JSON to the S3 raw zone
  - load_parquet_to_s3() → uploads the Parquet file to the S3 data lake zone

Both are idempotent (skip upload if the file already exists at the destination).
"""

import json
import logging
from typing import Any, Dict, List

from config.config import config
from utils.s3_utils import (
    get_processed_s3_key,
    get_raw_s3_key,
    upload_bytes,
    upload_file,
)

logger = logging.getLogger(__name__)


def load_raw_to_s3(raw_records: List[Dict[str, Any]], execution_date: str) -> str:
    """
    Upload raw JSON records to the S3 raw zone.

    Destination: s3://{bucket}/raw/{YYYY}/{MM}/{DD}/posts.json

    Args:
        raw_records:    Records returned by the extract step.
        execution_date: 'YYYY-MM-DD' string (determines the S3 path).

    Returns:
        Full S3 URI of the uploaded (or already-existing) object.
    """
    key  = get_raw_s3_key(execution_date)
    data = json.dumps(raw_records, indent=2).encode('utf-8')
    uri  = upload_bytes(data=data, bucket=config.S3_BUCKET_NAME, key=key, content_type='application/json')
    logger.info("Raw JSON archived to %s (%d records)", uri, len(raw_records))
    return uri


def load_parquet_to_s3(local_parquet_path: str, execution_date: str, run_id: str) -> str:
    """
    Upload the transformed Parquet file to the S3 data lake zone.

    Destination: s3://{bucket}/data/{YYYY}/{MM}/{DD}/{run_id}.parquet

    Args:
        local_parquet_path: Path to the local .parquet file (e.g. /tmp/transformed_<run_id>.parquet).
        execution_date:     'YYYY-MM-DD' string (determines the S3 path).
        run_id:             Unique run identifier (used in the filename).

    Returns:
        Full S3 URI of the uploaded (or already-existing) object.
    """
    key = get_processed_s3_key(execution_date, run_id)
    uri = upload_file(
        local_path=local_parquet_path,
        bucket=config.S3_BUCKET_NAME,
        key=key,
    )
    logger.info("Parquet file uploaded to %s", uri)
    return uri
