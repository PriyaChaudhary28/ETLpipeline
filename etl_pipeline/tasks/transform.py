"""
tasks/transform.py
==================
Transform step: clean, normalise, and enrich raw API records.

Operations (in order):
  1. Validate required source columns exist
  2. Drop rows with any null values
  3. Deduplicate on the 'id' primary key
  4. Normalise all column names to snake_case
  5. Coerce data types
  6. Add audit columns: ingested_at (UTC ISO-8601), pipeline_run_id
  7. Save to /tmp/transformed_{run_id}.parquet (Parquet + Snappy compression)
"""

import logging
import re
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List

import pandas as pd

logger = logging.getLogger(__name__)

# These columns must be present in the raw JSON records
REQUIRED_SOURCE_COLUMNS = ['userId', 'id', 'title', 'body']


def _to_snake_case(name: str) -> str:
    """Convert camelCase / PascalCase identifier to snake_case."""
    s1 = re.sub(r'(.)([A-Z][a-z]+)', r'\1_\2', name)
    return re.sub(r'([a-z0-9])([A-Z])', r'\1_\2', s1).lower()


def transform(raw_records: List[Dict[str, Any]], run_id: str = None) -> pd.DataFrame:
    """
    Transform a list of raw post records into a clean, audit-enriched DataFrame.

    Args:
        raw_records: List of raw dicts from the extract step.
        run_id:      Pipeline run identifier added as an audit column.

    Returns:
        Cleaned Pandas DataFrame ready for Parquet export.

    Raises:
        ValueError: if raw_records is empty or missing required columns.
    """
    if run_id is None:
        run_id = str(uuid.uuid4())

    # ---------------------------------------------------------------- validate
    if not raw_records:
        raise ValueError("Empty records list — nothing to transform.")

    sample_keys = set(raw_records[0].keys())
    missing = [col for col in REQUIRED_SOURCE_COLUMNS if col not in sample_keys]
    if missing:
        raise ValueError(
            f"Required columns missing from raw data: {missing}. "
            f"Available columns: {sorted(sample_keys)}"
        )

    logger.info("Starting transformation. Input records: %d", len(raw_records))

    df = pd.DataFrame(raw_records)

    # ---------------------------------------------------------------- drop nulls
    pre_null = len(df)
    df = df.dropna()
    dropped_nulls = pre_null - len(df)
    if dropped_nulls:
        logger.info("Dropped %d rows containing null values", dropped_nulls)

    # ---------------------------------------------------------------- deduplicate
    pre_dedup = len(df)
    df = df.drop_duplicates(subset=['id'])
    dropped_dupes = pre_dedup - len(df)
    if dropped_dupes:
        logger.info("Dropped %d duplicate rows (by id)", dropped_dupes)

    # ---------------------------------------------------------------- snake_case columns
    df.columns = [_to_snake_case(col) for col in df.columns]

    # ---------------------------------------------------------------- type coercion
    df['id']      = df['id'].astype(int)
    df['user_id'] = df['user_id'].astype(int)
    df['title']   = df['title'].astype(str).str.strip()
    df['body']    = df['body'].astype(str).str.strip()

    # ---------------------------------------------------------------- audit columns
    df['ingested_at']     = datetime.now(timezone.utc).isoformat()
    df['pipeline_run_id'] = run_id

    logger.info(
        "Transformation complete. Output: %d rows × %d columns — %s",
        len(df), len(df.columns), list(df.columns),
    )
    return df


def save_parquet(df: pd.DataFrame, run_id: str) -> str:
    """
    Persist the transformed DataFrame to a Parquet file in /tmp.

    Args:
        df:     Cleaned DataFrame from transform().
        run_id: Used to make the filename unique per pipeline run.

    Returns:
        Absolute path of the saved Parquet file.
    """
    path = f"/tmp/transformed_{run_id}.parquet"
    df.to_parquet(path, index=False, engine='pyarrow', compression='snappy')
    logger.info("Saved %d rows to %s", len(df), path)
    return path
