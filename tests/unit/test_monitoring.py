"""Unit tests for Prometheus metrics and alerting modules."""

from unittest.mock import MagicMock, patch
import pytest

from src.monitoring.alerts import send_email_alert, send_pipeline_alert, send_slack_alert
from src.monitoring.metrics import (
    record_api_latency,
    record_ingestion_rows,
    record_pipeline_duration,
    record_task_retry,
    record_validation_failure,
)


def test_record_prometheus_metrics():
    # Verify metric functions execute cleanly without raising exceptions
    record_pipeline_duration("test_pipeline", 12.5, status="success")
    record_ingestion_rows("test_pipeline", 100, symbol="AAPL", source="yfinance")
    record_validation_failure("test_pipeline", suite_name="market_data_suite")
    record_api_latency("yfinance", "AAPL", 0.45)
    record_task_retry("test_pipeline", "task_ingest")


def test_slack_alert_unconfigured():
    with patch.dict("os.environ", {"SLACK_WEBHOOK_URL": ""}):
        result = send_slack_alert("test_dag", "task1", "run1", "Test Error")
        assert result is False


@patch("src.monitoring.alerts.requests.post")
def test_slack_alert_success(mock_post):
    mock_resp = MagicMock()
    mock_resp.raise_for_status.return_value = None
    mock_post.return_value = mock_resp

    with patch.dict("os.environ", {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/test"}):
        result = send_slack_alert("test_dag", "task1", "run1", "Test Error")
        assert result is True
        assert mock_post.called


def test_email_alert_unconfigured():
    with patch.dict("os.environ", {"SMTP_HOST": "", "SMTP_USER": ""}):
        result = send_email_alert("test_dag", "task1", "run1", "Test Error")
        assert result is False


def test_send_pipeline_alert_safe_execution():
    # Ensure send_pipeline_alert swallows alerting exceptions without raising
    with patch("src.monitoring.alerts.send_slack_alert", side_effect=Exception("Slack offline")):
        # Should complete cleanly without raising Exception
        send_pipeline_alert("test_dag", "task1", "run1", "Test Error")
