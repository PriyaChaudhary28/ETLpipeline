"""
dags/etl_pipeline_dag.py
========================
Airflow DAG: automated_etl_pipeline

Schedule: @daily with catchup=True (supports backfill).
Task order: extract → transform → load_s3 → load_snowflake

Every task has:
  - retries=3, retry_delay=5 min, execution_timeout=30 min
  - on_failure_callback → Slack failure alert

DAG level:
  - sla_miss_callback → Slack SLA alert (2-hour SLA on each task)
  - on_success_callback → Slack success alert

Data is passed between tasks via XCom (JSON-serialisable structures only).
"""

import logging
from datetime import datetime, timedelta, timezone

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from tasks.extract import extract
from tasks.load_s3 import load_parquet_to_s3, load_raw_to_s3
from tasks.load_snowflake import load_to_snowflake
from tasks.transform import save_parquet, transform
from utils.slack_alert import send_failure_alert, send_sla_alert, send_success_alert

logger = logging.getLogger(__name__)

# ------------------------------------------------------------------ defaults
DEFAULT_ARGS = {
    'owner':                 'data-engineering',
    'depends_on_past':       False,
    'email_on_failure':      False,
    'email_on_retry':        False,
    'retries':               3,
    'retry_delay':           timedelta(minutes=5),
    'execution_timeout':     timedelta(minutes=30),
    'on_failure_callback':   send_failure_alert,
}

# ------------------------------------------------------------------ callables

def _extract(**context) -> None:
    """Fetch posts from the API (or S3 cache) and push results to XCom."""
    execution_date = context['ds']        # 'YYYY-MM-DD'
    run_id         = context['run_id']    # Airflow run_id (unique per DAG run)
    ti             = context['task_instance']

    logger.info("Extract started: execution_date=%s run_id=%s", execution_date, run_id)

    raw_records = extract(execution_date=execution_date, run_id=run_id)

    # Archive raw JSON to S3 for lineage / auditing
    load_raw_to_s3(raw_records=raw_records, execution_date=execution_date)

    ti.xcom_push(key='raw_records', value=raw_records)
    ti.xcom_push(key='run_id',      value=run_id)
    logger.info("Extract complete: %d records", len(raw_records))


def _transform(**context) -> None:
    """Clean raw records, add audit columns, save as Parquet."""
    ti             = context['task_instance']
    execution_date = context['ds']

    raw_records = ti.xcom_pull(task_ids='extract', key='raw_records')
    run_id      = ti.xcom_pull(task_ids='extract', key='run_id')

    if not raw_records:
        raise ValueError("XCom: no raw_records received from extract task")

    logger.info("Transform started: execution_date=%s run_id=%s", execution_date, run_id)

    df           = transform(raw_records=raw_records, run_id=run_id)
    parquet_path = save_parquet(df=df, run_id=run_id)

    ti.xcom_push(key='parquet_path', value=parquet_path)
    ti.xcom_push(key='run_id',       value=run_id)
    logger.info("Transform complete: %d rows saved to %s", len(df), parquet_path)


def _load_s3(**context) -> None:
    """Upload the transformed Parquet file to the S3 data lake."""
    ti             = context['task_instance']
    execution_date = context['ds']

    parquet_path = ti.xcom_pull(task_ids='transform', key='parquet_path')
    run_id       = ti.xcom_pull(task_ids='transform', key='run_id')

    if not parquet_path:
        raise ValueError("XCom: no parquet_path received from transform task")

    logger.info("Load S3 started: execution_date=%s run_id=%s", execution_date, run_id)

    s3_uri = load_parquet_to_s3(
        local_parquet_path=parquet_path,
        execution_date=execution_date,
        run_id=run_id,
    )

    ti.xcom_push(key='s3_uri', value=s3_uri)
    ti.xcom_push(key='run_id', value=run_id)
    logger.info("Load S3 complete: %s", s3_uri)


def _load_snowflake(**context) -> None:
    """COPY from S3 stage into Snowflake, then MERGE into the production table."""
    ti             = context['task_instance']
    execution_date = context['ds']

    run_id = ti.xcom_pull(task_ids='load_s3', key='run_id')

    if not run_id:
        raise ValueError("XCom: no run_id received from load_s3 task")

    logger.info("Load Snowflake started: execution_date=%s run_id=%s", execution_date, run_id)

    rows_upserted = load_to_snowflake(execution_date=execution_date, run_id=run_id)
    logger.info("Load Snowflake complete: %d rows upserted", rows_upserted)


# ------------------------------------------------------------------ DAG definition
with DAG(
    dag_id='automated_etl_pipeline',
    description='Daily ETL: JSONPlaceholder API → S3 data lake → Snowflake DWH',
    schedule_interval='@daily',
    start_date=pendulum.datetime(2024, 1, 1, tz='UTC'),
    catchup=True,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=['etl', 'posts', 's3', 'snowflake'],
    sla_miss_callback=send_sla_alert,
    on_success_callback=send_success_alert,
) as dag:

    extract_task = PythonOperator(
        task_id='extract',
        python_callable=_extract,
        sla=timedelta(hours=2),
    )

    transform_task = PythonOperator(
        task_id='transform',
        python_callable=_transform,
        sla=timedelta(hours=2),
    )

    load_s3_task = PythonOperator(
        task_id='load_s3',
        python_callable=_load_s3,
        sla=timedelta(hours=2),
    )

    load_snowflake_task = PythonOperator(
        task_id='load_snowflake',
        python_callable=_load_snowflake,
        sla=timedelta(hours=2),
    )

    # ---- pipeline order ----
    extract_task >> transform_task >> load_s3_task >> load_snowflake_task
