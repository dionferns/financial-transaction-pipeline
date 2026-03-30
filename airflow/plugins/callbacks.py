"""Airflow alert callbacks for DAG and task failure notification.

Sends structured alerts to Slack and/or email when a DAG or task fails.
Configured entirely via environment variables so no credentials touch the DAG
files themselves.
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from typing import Any

import requests

from src.utils.logging_config import get_logger

logger = get_logger(__name__)


def _build_slack_message(context: dict[str, Any]) -> str:
    """Construct a structured Slack alert payload from Airflow task context.

    Args:
        context: Airflow task context dict provided by the callback mechanism.

    Returns:
        JSON-serialised Slack Block Kit message string.
    """
    dag_id = context.get("dag").dag_id if context.get("dag") else "unknown"
    task_id = context.get("task_instance").task_id if context.get("task_instance") else "unknown"
    execution_date = context.get("execution_date", datetime.utcnow()).isoformat()
    log_url = context.get("task_instance").log_url if context.get("task_instance") else "#"
    exception = str(context.get("exception", "No exception details available"))

    blocks = [
        {
            "type": "header",
            "text": {"type": "plain_text", "text": "Pipeline Alert: Task Failure"},
        },
        {
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*DAG:*\n`{dag_id}`"},
                {"type": "mrkdwn", "text": f"*Task:*\n`{task_id}`"},
                {"type": "mrkdwn", "text": f"*Execution Date:*\n{execution_date}"},
                {"type": "mrkdwn", "text": f"*Environment:*\n{os.getenv('ENVIRONMENT', 'unknown')}"},
            ],
        },
        {
            "type": "section",
            "text": {"type": "mrkdwn", "text": f"*Error:*\n```{exception[:500]}```"},
        },
        {
            "type": "actions",
            "elements": [
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "View Logs"},
                    "url": log_url,
                }
            ],
        },
    ]
    return json.dumps({"blocks": blocks})


def on_failure_callback(context: dict[str, Any]) -> None:
    """Airflow task failure callback — sends a Slack alert.

    Attach this function to any task or DAG default_args as the
    ``on_failure_callback``. It will fire whenever a task exhausts its retries.

    Args:
        context: Airflow task execution context.
    """
    webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    if not webhook_url:
        logger.warning("SLACK_WEBHOOK_URL not configured — skipping Slack alert")
        return

    payload = _build_slack_message(context)
    try:
        response = requests.post(
            webhook_url,
            data=payload,
            headers={"Content-Type": "application/json"},
            timeout=10,
        )
        response.raise_for_status()
        logger.info("Slack alert sent successfully")
    except requests.RequestException as exc:
        # Never let alerting failure mask the original pipeline failure.
        logger.error("Failed to send Slack alert", extra={"error": str(exc)})


def on_sla_miss_callback(
    dag: Any,
    task_list: str,
    blocking_task_list: str,
    slas: Any,
    blocking_tis: Any,
) -> None:
    """Airflow SLA miss callback — logs a structured warning.

    Args:
        dag: The DAG object that missed its SLA.
        task_list: Comma-separated list of tasks that missed SLA.
        blocking_task_list: Tasks that blocked SLA completion.
        slas: SLA objects that were breached.
        blocking_tis: Task instances responsible for the block.
    """
    logger.warning(
        "SLA missed",
        extra={
            "dag_id": dag.dag_id,
            "task_list": task_list,
            "blocking_task_list": blocking_task_list,
        },
    )

    webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    if not webhook_url:
        return

    payload = json.dumps(
        {
            "text": (
                f":warning: *SLA Missed* — DAG `{dag.dag_id}`\n"
                f"Tasks: `{task_list}`\n"
                f"Blocked by: `{blocking_task_list}`"
            )
        }
    )
    try:
        requests.post(webhook_url, data=payload, headers={"Content-Type": "application/json"}, timeout=10)
    except requests.RequestException as exc:
        logger.error("Failed to send SLA miss alert", extra={"error": str(exc)})
