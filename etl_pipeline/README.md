# Automated Cloud ETL Pipeline

A production-ready daily ETL pipeline that pulls data from a REST API, stages it in AWS S3, and loads it into Snowflake — orchestrated by Apache Airflow with Slack alerting on every outcome.

## Architecture

```
JSONPlaceholder API
        │
        ▼
  [ Extract ]  ──────────────────────────────► S3 raw zone
        │                                   (raw/{YYYY}/{MM}/{DD}/posts.json)
        ▼
  [ Transform ]  (Pandas: clean, deduplicate,
        │         snake_case, audit columns)
        ▼
  [ Load S3 ]  ──────────────────────────────► S3 data lake
        │                                   (data/{YYYY}/{MM}/{DD}/{run_id}.parquet)
        ▼
  [ Load Snowflake ]  (COPY INTO staging → MERGE into POSTS)
        │
        ▼
     Snowflake DWH  (POSTS table — upserted, no duplicates)

Orchestration : Apache Airflow 2.8.0 (CeleryExecutor)
Alerting      : Slack — failure / SLA miss / success
```

## Stack

| Layer | Technology |
|---|---|
| Orchestration | Apache Airflow 2.8.0 |
| Data Lake | AWS S3 |
| Data Warehouse | Snowflake |
| Transformation | Pandas + PyArrow |
| Alerting | Slack Incoming Webhooks |
| Infrastructure | Docker + Docker Compose |
| Testing | pytest + unittest.mock |

---

## How To Run (3 steps)

### Step 1 — Fill `credentials.env`

Open `credentials.env` at the project root. Every placeholder has an inline comment explaining exactly what it is and where to get it.

```
# Windows
notepad credentials.env

# macOS / Linux
nano credentials.env
```

**You need to provide:**
- AWS access key + secret (IAM user with S3FullAccess)
- S3 bucket name (created in the AWS Console)
- Snowflake account identifier, username, password
- Snowflake warehouse, database, and schema names
- Slack incoming webhook URL

### Step 2 — Run the Snowflake setup SQL (once)

Open `sql/create_tables.sql` in your Snowflake worksheet and run it.  
This creates:
- `POSTS` — production target table
- `POSTS_STAGING` — staging buffer for MERGE operations
- `ETL_STAGE` — external stage pointing to your S3 bucket

### Step 3 — Start the pipeline

```bash
cd docker
docker-compose up --build
```

First startup takes a few minutes as Docker pulls images and initialises Airflow.

### Step 4 — Enable the DAG

Open [http://localhost:8080](http://localhost:8080)

```
Username : airflow
Password : airflow
```

Toggle **automated_etl_pipeline** to ON.  
The DAG will start running immediately and back-fill any missed days automatically.

---

## Run Tests (no credentials needed)

All tests are fully mocked — no AWS, Snowflake, or Slack access required.

```bash
# Install dependencies (one-time)
pip install -r requirements.txt

# Run all tests from the project root
cd etl_pipeline
pytest tests/ -v
```

Expected output:

```
tests/test_extract.py::TestExtract::test_returns_list_of_records         PASSED
tests/test_extract.py::TestExtract::test_returned_records_have_expected_keys PASSED
tests/test_extract.py::TestExtract::test_pagination_accumulates_records  PASSED
tests/test_extract.py::TestExtract::test_http_error_propagates           PASSED
tests/test_extract.py::TestExtract::test_idempotent_skips_api_and_returns_s3_data PASSED
tests/test_transform.py::TestTransform::test_output_is_dataframe         PASSED
... (all green)
```

---

## Backfill

Process historical date ranges without re-triggering already-completed runs:

```bash
# Make executable (Linux / macOS)
chmod +x scripts/backfill.sh

# Backfill January 2024
./scripts/backfill.sh 2024-01-01 2024-01-31
```

---

## Project Structure

```
etl_pipeline/
├── credentials.env              ← Fill this first — ALL credentials live here
│
├── dags/
│   └── etl_pipeline_dag.py      ← Airflow DAG (schedule, tasks, callbacks)
│
├── tasks/
│   ├── extract.py               ← Fetch from REST API with retry + idempotency
│   ├── transform.py             ← Pandas clean/normalise/audit
│   ├── load_s3.py               ← Upload raw JSON + Parquet to S3
│   └── load_snowflake.py        ← COPY INTO staging → MERGE into POSTS
│
├── utils/
│   ├── s3_utils.py              ← boto3 helpers (upload, exists check, key builders)
│   ├── snowflake_utils.py       ← Snowflake connection, COPY INTO, MERGE
│   └── slack_alert.py           ← Failure / SLA / success Slack messages
│
├── config/
│   └── config.py                ← Central lazy config (reads from env vars)
│
├── tests/
│   ├── test_extract.py
│   ├── test_transform.py
│   └── test_load.py
│
├── sql/
│   └── create_tables.sql        ← Run once in Snowflake before first pipeline run
│
├── docker/
│   ├── Dockerfile               ← Extends apache/airflow:2.8.0
│   └── docker-compose.yml       ← webserver, scheduler, worker, postgres, redis
│
├── scripts/
│   └── backfill.sh              ← Historical backfill helper
│
├── conftest.py                  ← pytest path + test env var setup
└── requirements.txt
```

---

## Data Flow (step by step)

| Step | What happens |
|---|---|
| **Extract** | Calls `https://jsonplaceholder.typicode.com/posts` with pagination. Retries on transient network errors (tenacity, 3 attempts, exponential back-off). Checks S3 for today's raw file first — skips API call if already there (idempotent). |
| **Transform** | Loads records into a Pandas DataFrame. Drops nulls. Deduplicates on `id`. Normalises column names to `snake_case`. Adds `ingested_at` (UTC) and `pipeline_run_id` audit columns. Saves to `/tmp/transformed_{run_id}.parquet`. |
| **Load S3** | Uploads the Parquet file to `s3://{bucket}/data/{YYYY}/{MM}/{DD}/{run_id}.parquet`. Skips if already present (idempotent). Also archives raw JSON to `s3://{bucket}/raw/…`. |
| **Load Snowflake** | COPY INTO `POSTS_STAGING` from the S3 external stage (bulk load). Then MERGE INTO `POSTS` (upsert on `id`) — safe to re-run without creating duplicates. |

---

## Credentials Checklist

Before running, confirm all of the following:

- [ ] `AWS_ACCESS_KEY_ID` filled in `credentials.env`
- [ ] `AWS_SECRET_ACCESS_KEY` filled in `credentials.env`
- [ ] S3 bucket created and `S3_BUCKET_NAME` filled in `credentials.env`
- [ ] Snowflake account identifier filled in `credentials.env`
- [ ] Snowflake warehouse created and `SNOWFLAKE_WAREHOUSE` filled in `credentials.env`
- [ ] Snowflake database created and `SNOWFLAKE_DATABASE` filled in `credentials.env`
- [ ] Snowflake schema created and `SNOWFLAKE_SCHEMA` filled in `credentials.env`
- [ ] `sql/create_tables.sql` executed in Snowflake worksheet
- [ ] Slack app created and `SLACK_WEBHOOK_URL` filled in `credentials.env`

---

## Monitoring

| Channel | Where |
|---|---|
| Airflow UI | http://localhost:8080 — task logs, DAG run history, retry status |
| Slack | Automatic alerts on task failure, SLA miss, and DAG success |
| S3 raw archive | `s3://{bucket}/raw/{YYYY}/{MM}/{DD}/posts.json` |
| S3 data lake | `s3://{bucket}/data/{YYYY}/{MM}/{DD}/{run_id}.parquet` |
| Snowflake | `SELECT * FROM ETL_DB.ETL_SCHEMA.POSTS ORDER BY ingested_at DESC LIMIT 100;` |
