"""
utils/snowflake_utils.py
========================
Snowflake connection helpers used by the load task.
Uses snowflake-connector-python. All credentials come from config.

Key functions:
  - snowflake_connection() — context manager, auto-closes on exit
  - copy_into()            — COPY INTO from S3 stage into a Snowflake table
  - merge_posts()          — MERGE (upsert) from staging into target table
"""

import logging
from contextlib import contextmanager
from typing import Any, Dict, Optional

import snowflake.connector
from snowflake.connector import DictCursor

from config.config import config

logger = logging.getLogger(__name__)


def _get_connection() -> snowflake.connector.SnowflakeConnection:
    """Open and return a new Snowflake connection using credentials from config."""
    logger.info(
        "Opening Snowflake connection: account=%s user=%s database=%s schema=%s warehouse=%s",
        config.SNOWFLAKE_ACCOUNT,
        config.SNOWFLAKE_USER,
        config.SNOWFLAKE_DATABASE,
        config.SNOWFLAKE_SCHEMA,
        config.SNOWFLAKE_WAREHOUSE,
    )
    return snowflake.connector.connect(
        account=config.SNOWFLAKE_ACCOUNT,
        user=config.SNOWFLAKE_USER,
        password=config.SNOWFLAKE_PASSWORD,
        database=config.SNOWFLAKE_DATABASE,
        schema=config.SNOWFLAKE_SCHEMA,
        warehouse=config.SNOWFLAKE_WAREHOUSE,
        role=config.SNOWFLAKE_ROLE,
        session_parameters={'QUERY_TAG': 'etl_pipeline'},
    )


@contextmanager
def snowflake_connection():
    """Context manager: open a Snowflake connection, yield it, then close it cleanly."""
    conn = _get_connection()
    try:
        yield conn
    finally:
        conn.close()
        logger.info("Snowflake connection closed")


def execute_query(sql: str, params: Optional[Dict[str, Any]] = None) -> list:
    """Execute an arbitrary SQL query and return all result rows as dicts."""
    with snowflake_connection() as conn:
        with conn.cursor(DictCursor) as cur:
            logger.debug("Executing SQL: %.200s", sql)
            cur.execute(sql, params or {})
            results = cur.fetchall()
            logger.info("Query returned %d rows", len(results))
            return results


def copy_into(table: str, stage: str, s3_key: str) -> int:
    """
    Execute COPY INTO to load a Parquet file from an S3 stage into a Snowflake table.

    Args:
        table:   Fully-qualified or simple table name (e.g. 'POSTS_STAGING')
        stage:   Snowflake stage name (e.g. 'ETL_STAGE')
        s3_key:  S3 object key path under the stage URL

    Returns:
        Total number of rows loaded.
    """
    sql = f"""
        COPY INTO {table}
        FROM @{stage}/{s3_key}
        FILE_FORMAT = (TYPE = PARQUET SNAPPY_COMPRESSION = TRUE)
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        ON_ERROR = ABORT_STATEMENT
        PURGE = FALSE
    """
    with snowflake_connection() as conn:
        with conn.cursor(DictCursor) as cur:
            logger.info("COPY INTO %s from @%s/%s", table, stage, s3_key)
            cur.execute(sql)
            results = cur.fetchall()
            rows_loaded = sum(int(row.get('rows_loaded', 0)) for row in results)
            logger.info("COPY INTO loaded %d rows into %s", rows_loaded, table)
            return rows_loaded


def merge_posts(staging_table: str, target_table: str) -> int:
    """
    MERGE (upsert) from staging table into the target POSTS table.
    Handles reruns safely — rows that already exist are updated, new rows are inserted.

    Args:
        staging_table: Fully-qualified staging table name
        target_table:  Fully-qualified target table name

    Returns:
        Total rows affected (inserted + updated).
    """
    sql = f"""
        MERGE INTO {target_table} AS target
        USING {staging_table} AS source
        ON target.id = source.id
        WHEN MATCHED THEN UPDATE SET
            target.user_id         = source.user_id,
            target.title           = source.title,
            target.body            = source.body,
            target.ingested_at     = source.ingested_at,
            target.pipeline_run_id = source.pipeline_run_id
        WHEN NOT MATCHED THEN INSERT (
            id, user_id, title, body, ingested_at, pipeline_run_id
        ) VALUES (
            source.id,
            source.user_id,
            source.title,
            source.body,
            source.ingested_at,
            source.pipeline_run_id
        )
    """
    with snowflake_connection() as conn:
        with conn.cursor(DictCursor) as cur:
            logger.info("MERGE from %s into %s", staging_table, target_table)
            cur.execute(sql)
            result = cur.fetchone() or {}
            rows_inserted = int(result.get('number of rows inserted', 0))
            rows_updated  = int(result.get('number of rows updated',  0))
            logger.info(
                "MERGE complete: %d inserted, %d updated (total %d)",
                rows_inserted, rows_updated, rows_inserted + rows_updated,
            )
            return rows_inserted + rows_updated
