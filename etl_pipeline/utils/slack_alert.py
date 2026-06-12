"""
utils/slack_alert.py
====================
Slack webhook notification functions called by the Airflow DAG as callbacks.

Functions:
  - send_failure_alert(context)  → on_failure_callback on every task
  - send_sla_alert(...)          → sla_miss_callback on the DAG
  - send_success_alert(context)  → on_success_callback on the DAG

Messages include: DAG name, task, execution date, error info, log URL.
Webhook URL is read from config (SLACK_WEBHOOK_URL env var).
Network errors are swallowed so Slack failures never crash the pipeline.
"""

import logging
from typing import Any, Dict, List, Optional

import requests

from config.config import config

logger = logging.getLogger(__name__)

_REQUEST_TIMEOUT_SECONDS = 10


def _post_to_slack(payload: Dict[str, Any]) -> None:
    """POST a message payload to the configured Slack incoming webhook."""
    try:
        response = requests.post(
            config.SLACK_WEBHOOK_URL,
            json=payload,
            timeout=_REQUEST_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        logger.info("Slack notification delivered (HTTP %s)", response.status_code)
    except requests.RequestException as exc:
        # Never let Slack alerting break the pipeline.
        logger.error("Slack notification failed (will not retry): %s", exc)


def _build_log_url(context: Dict[str, Any]) -> str:
    """Attempt to construct the Airflow task-log URL from the run context."""
    try:
        ti = context.get('task_instance')
        base_url = context.get('conf').get('webserver', 'base_url')
        if ti and base_url:
            return (
                f"{base_url}/log?"
                f"dag_id={ti.dag_id}"
                f"&task_id={ti.task_id}"
                f"&execution_date={ti.execution_date}"
            )
    except Exception:
        pass
    return "http://localhost:8080"


def send_failure_alert(context: Dict[str, Any]) -> None:
    """Send a red Slack alert when any DAG task fails."""
    ti           = context.get('task_instance')
    exception    = context.get('exception', 'Unknown error')
    dag_id       = ti.dag_id       if ti else 'unknown'
    task_id      = ti.task_id      if ti else 'unknown'
    exec_date    = str(ti.execution_date) if ti else 'unknown'
    log_url      = _build_log_url(context)

    payload = {
        "attachments": [
            {
                "color": "#FF0000",
                "title": f":red_circle: ETL Task Failed — {dag_id}.{task_id}",
                "fields": [
                    {"title": "DAG",            "value": dag_id,                 "short": True},
                    {"title": "Task",           "value": task_id,                "short": True},
                    {"title": "Execution Date", "value": exec_date,              "short": True},
                    {"title": "Error",          "value": str(exception)[:500],   "short": False},
                    {"title": "Logs",           "value": log_url,                "short": False},
                ],
                "footer": "ETL Pipeline | Automated Alert",
            }
        ]
    }
    logger.info("Sending failure alert for %s.%s", dag_id, task_id)
    _post_to_slack(payload)


def send_sla_alert(
    dag: Any,
    task_list: Optional[List] = None,
    blocking_task_list: Optional[List] = None,
    slas: Optional[List] = None,
    blocking_tis: Optional[List] = None,
) -> None:
    """Send an orange Slack alert on SLA miss (called by Airflow's sla_miss_callback)."""
    dag_id   = dag.dag_id if dag else 'unknown'
    sla_info = ', '.join(str(s) for s in (slas or [])) or 'SLA exceeded — check Airflow UI'

    payload = {
        "attachments": [
            {
                "color": "#FFA500",
                "title": f":warning: ETL SLA Missed — {dag_id}",
                "fields": [
                    {"title": "DAG",             "value": dag_id,                      "short": True},
                    {"title": "SLA Details",     "value": sla_info,                    "short": False},
                    {"title": "Blocking Tasks",  "value": str(blocking_task_list or []), "short": False},
                ],
                "footer": "ETL Pipeline | Automated Alert",
            }
        ]
    }
    logger.info("Sending SLA alert for DAG %s", dag_id)
    _post_to_slack(payload)


def send_success_alert(context: Dict[str, Any]) -> None:
    """Send a green Slack alert when the full DAG run completes successfully."""
    ti        = context.get('task_instance')
    dag_run   = context.get('dag_run')
    dag_id    = ti.dag_id       if ti      else 'unknown'
    exec_date = str(ti.execution_date) if ti else 'unknown'
    run_id    = dag_run.run_id  if dag_run else 'unknown'

    payload = {
        "attachments": [
            {
                "color": "#36a64f",
                "title": f":white_check_mark: ETL Pipeline Succeeded — {dag_id}",
                "fields": [
                    {"title": "DAG",            "value": dag_id,    "short": True},
                    {"title": "Run ID",         "value": run_id,    "short": True},
                    {"title": "Execution Date", "value": exec_date, "short": True},
                ],
                "footer": "ETL Pipeline | Automated Alert",
            }
        ]
    }
    logger.info("Sending success alert for DAG %s", dag_id)
    _post_to_slack(payload)
