"""
tasks/load_snowflake.py
=======================
Load step — Snowflake: COPY Parquet from S3 into a staging table,
then MERGE (upsert) into the production POSTS table.

Strategy:
  1. COPY INTO POSTS_STAGING  — fast bulk load via the S3 external stage
  2. MERGE INTO POSTS          — idempotent upsert on primary key (id)
     → existing rows are updated, new rows are inserted
     → re-running the pipeline for the same date is safe

All credentials come from config (env vars → credentials.env).
"""

import logging

from config.config import config
from utils.s3_utils import get_processed_s3_key
from utils.snowflake_utils import copy_into, merge_posts

logger = logging.getLogger(__name__)

# Snowflake table names (must match sql/create_tables.sql)
_TARGET_TABLE  = 'POSTS'
_STAGING_TABLE = 'POSTS_STAGING'


def load_to_snowflake(execution_date: str, run_id: str) -> int:
    """
    Load transformed data from S3 into Snowflake via COPY INTO + MERGE.

    Args:
        execution_date: 'YYYY-MM-DD' string — used to locate the S3 Parquet file.
        run_id:         Unique pipeline run identifier.

    Returns:
        Total rows upserted into the target POSTS table (inserted + updated).
    """
    s3_key = get_processed_s3_key(execution_date, run_id)

    logger.info(
        "Loading s3://%s/%s into Snowflake (stage=%s staging_table=%s)",
        config.S3_BUCKET_NAME, s3_key, config.SNOWFLAKE_STAGE, _STAGING_TABLE,
    )

    # ---- Step 1: bulk-load from S3 stage into the staging table ----
    staging_rows = copy_into(
        table=_STAGING_TABLE,
        stage=config.SNOWFLAKE_STAGE,
        s3_key=s3_key,
    )
    logger.info("COPY INTO staging loaded %d rows", staging_rows)

    # ---- Step 2: upsert from staging into the production table ----
    fully_qualified_staging = (
        f"{config.SNOWFLAKE_DATABASE}.{config.SNOWFLAKE_SCHEMA}.{_STAGING_TABLE}"
    )
    fully_qualified_target = (
        f"{config.SNOWFLAKE_DATABASE}.{config.SNOWFLAKE_SCHEMA}.{_TARGET_TABLE}"
    )

    upserted_rows = merge_posts(
        staging_table=fully_qualified_staging,
        target_table=fully_qualified_target,
    )
    logger.info(
        "MERGE complete: %d rows upserted into %s", upserted_rows, fully_qualified_target
    )

    return upserted_rows
