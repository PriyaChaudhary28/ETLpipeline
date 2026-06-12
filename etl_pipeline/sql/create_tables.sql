-- ============================================================
-- ETL Pipeline: Snowflake Setup Script
-- ============================================================
-- Run this ONCE in your Snowflake worksheet BEFORE starting the pipeline.
-- Steps:
--   1. Paste this entire file into a Snowflake worksheet.
--   2. Replace the three placeholder values in Step 4 with your real values.
--   3. Run all statements top-to-bottom.
--   4. Confirm SHOW TABLES and SHOW STAGES output at the bottom.
-- ============================================================

-- Step 1: Activate the warehouse, database, and schema
--         (change these if you used different names in credentials.env)
USE WAREHOUSE ETL_WH;
USE DATABASE  ETL_DB;
USE SCHEMA    ETL_SCHEMA;


-- ============================================================
-- Step 2: Create the production target table
-- ============================================================
CREATE TABLE IF NOT EXISTS POSTS (
    id              INTEGER         NOT NULL  PRIMARY KEY,
    user_id         INTEGER         NOT NULL,
    title           VARCHAR(1000)   NOT NULL,
    body            VARCHAR(10000)  NOT NULL,
    ingested_at     TIMESTAMP_TZ    NOT NULL,
    pipeline_run_id VARCHAR(100)    NOT NULL
);


-- ============================================================
-- Step 3: Create the staging table (buffer for MERGE operations)
--
-- The pipeline:
--   a) COPY INTO POSTS_STAGING (fast bulk load from S3)
--   b) MERGE INTO POSTS         (upsert on primary key id)
--
-- This pattern keeps the production table always consistent even on reruns.
-- ============================================================
CREATE TABLE IF NOT EXISTS POSTS_STAGING (
    id              INTEGER         NOT NULL,
    user_id         INTEGER         NOT NULL,
    title           VARCHAR(1000)   NOT NULL,
    body            VARCHAR(10000)  NOT NULL,
    ingested_at     TIMESTAMP_TZ    NOT NULL,
    pipeline_run_id VARCHAR(100)    NOT NULL
);


-- ============================================================
-- Step 4: Create the external S3 stage
--
-- Replace these three placeholders with your real values:
--   <YOUR_S3_BUCKET_NAME>    → value of S3_BUCKET_NAME  in credentials.env
--   <YOUR_AWS_ACCESS_KEY>    → value of AWS_ACCESS_KEY_ID in credentials.env
--   <YOUR_AWS_SECRET_KEY>    → value of AWS_SECRET_ACCESS_KEY in credentials.env
-- ============================================================
CREATE OR REPLACE STAGE ETL_STAGE
    URL = 's3://<YOUR_S3_BUCKET_NAME>/data/'
    CREDENTIALS = (
        AWS_KEY_ID     = '<YOUR_AWS_ACCESS_KEY>'
        AWS_SECRET_KEY = '<YOUR_AWS_SECRET_KEY>'
    )
    FILE_FORMAT = (
        TYPE               = 'PARQUET'
        SNAPPY_COMPRESSION = TRUE
    )
    COMMENT = 'External stage pointing to the ETL pipeline processed Parquet files in S3';


-- ============================================================
-- Step 5: Verify setup — you should see POSTS, POSTS_STAGING, and ETL_STAGE
-- ============================================================
SHOW TABLES;
SHOW STAGES;
