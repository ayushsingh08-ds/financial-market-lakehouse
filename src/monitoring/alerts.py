"""Alerting and notification module for pipeline failures.

Dispatches structured failure alerts via Slack Webhooks and SMTP Email.
All configurations are sourced strictly from environment settings.
Designed with robust error handling so alerting failures never crash pipeline execution.
"""

import os
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Optional
import requests

from src.common.config import settings
from src.common.logger import get_logger

logger = get_logger(__name__)


def send_slack_alert(
    dag_id: str,
    task_id: str,
    run_id: str,
    exception: str,
    log_url: Optional[str] = None,
) -> bool:
    """Send structured pipeline failure notification to Slack via Webhook.

    Args:
        dag_id: Identifier of DAG/pipeline.
        task_id: Identifier of failing task.
        run_id: Unique pipeline execution ID.
        exception: Error message string or exception context.
        log_url: Optional URL link to execution logs.

    Returns:
        bool: True if alert was dispatched successfully, False otherwise.
    """
    webhook_url = os.getenv("SLACK_WEBHOOK_URL", settings.SLACK_WEBHOOK_URL)
    if not webhook_url:
        logger.info("Slack alert skipped: SLACK_WEBHOOK_URL is not configured.")
        return False

    payload = {
        "text": f"🚨 *Pipeline Failure Alert: {dag_id}*",
        "blocks": [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": f"🚨 Pipeline Failure: {dag_id}"},
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*DAG ID:*\n{dag_id}"},
                    {"type": "mrkdwn", "text": f"*Task ID:*\n{task_id}"},
                    {"type": "mrkdwn", "text": f"*Run ID:*\n{run_id}"},
                    {"type": "mrkdwn", "text": f"*Log URL:*\n<{log_url or 'N/A'}>"},
                ],
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Exception Context:*\n```{str(exception)[:500]}```",
                },
            },
        ],
    }

    try:
        response = requests.post(webhook_url, json=payload, timeout=5)
        response.raise_for_status()
        logger.info(f"Successfully dispatched Slack alert for task '{task_id}'.")
        return True
    except Exception as err:
        logger.warning(f"Failed to dispatch Slack alert for task '{task_id}': {str(err)}")
        return False


def send_email_alert(
    dag_id: str,
    task_id: str,
    run_id: str,
    exception: str,
    log_url: Optional[str] = None,
) -> bool:
    """Send structured pipeline failure notification email via SMTP.

    Args:
        dag_id: Identifier of DAG/pipeline.
        task_id: Identifier of failing task.
        run_id: Unique pipeline execution ID.
        exception: Error message string or exception context.
        log_url: Optional URL link to execution logs.

    Returns:
        bool: True if email was sent successfully, False otherwise.
    """
    smtp_host = os.getenv("SMTP_HOST", "")
    smtp_port = int(os.getenv("SMTP_PORT", "587"))
    smtp_user = os.getenv("SMTP_USER", "")
    smtp_password = os.getenv("SMTP_PASSWORD", "")
    mail_from = os.getenv("SMTP_MAIL_FROM", smtp_user or "alerts@lakehouse.com")

    if not smtp_host or not smtp_user:
        logger.info("SMTP email alert skipped: SMTP_HOST/SMTP_USER is not configured.")
        return False

    msg = MIMEMultipart("alternative")
    msg["Subject"] = f"[ALERT] Pipeline Failure: {dag_id} - {task_id}"
    msg["From"] = mail_from
    msg["To"] = smtp_user

    body_text = (
        f"Pipeline Failure Summary\n"
        f"========================\n"
        f"DAG ID:    {dag_id}\n"
        f"Task ID:   {task_id}\n"
        f"Run ID:    {run_id}\n"
        f"Log URL:   {log_url or 'N/A'}\n\n"
        f"Error Details:\n{exception}\n"
    )
    msg.attach(MIMEText(body_text, "plain"))

    try:
        with smtplib.SMTP(smtp_host, smtp_port, timeout=5) as server:
            server.starttls()
            if smtp_password:
                server.login(smtp_user, smtp_password)
            server.sendmail(mail_from, [smtp_user], msg.as_string())
        logger.info(f"Successfully dispatched SMTP email alert for task '{task_id}'.")
        return True
    except Exception as err:
        logger.warning(f"Failed to dispatch SMTP email alert for task '{task_id}': {str(err)}")
        return False


def send_pipeline_alert(
    dag_id: str,
    task_id: str,
    run_id: str,
    exception: str,
    log_url: Optional[str] = None,
) -> None:
    """Convenience function to dispatch failure alerts across all configured channels.

    Guarantees exception isolation so alerting errors never crash pipeline execution.

    Args:
        dag_id: Identifier of DAG/pipeline.
        task_id: Identifier of failing task.
        run_id: Unique pipeline execution ID.
        exception: Error message string or exception context.
        log_url: Optional URL link to execution logs.
    """
    logger.info(f"Triggering failure alerts for DAG '{dag_id}', Task '{task_id}'...")
    try:
        send_slack_alert(dag_id, task_id, run_id, exception, log_url=log_url)
    except Exception as err:
        logger.warning(f"Slack alert handler exception caught safely: {str(err)}")

    try:
        send_email_alert(dag_id, task_id, run_id, exception, log_url=log_url)
    except Exception as err:
        logger.warning(f"Email alert handler exception caught safely: {str(err)}")
