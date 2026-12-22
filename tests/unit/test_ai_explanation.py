"""Unit test suite for AI Explanation Generator module."""

import pytest
from unittest.mock import MagicMock, patch
from src.ai.explanation_service import call_openrouter_api, generate_explanations


def test_call_openrouter_api_missing_key():
    """Verify ValueError is raised if OPENROUTER_API_KEY is missing."""
    snapshot = {"symbol": "AAPL", "date": "2026-07-26", "close_price": 187.8}
    with pytest.raises(ValueError, match="OPENROUTER_API_KEY environment variable is missing"):
        call_openrouter_api(snapshot, "openrouter/free", api_key="")


@patch("requests.post")
def test_call_openrouter_api_http_error(mock_post):
    """Verify RuntimeError is raised when OpenRouter returns non-200 HTTP status."""
    mock_resp = MagicMock()
    mock_resp.status_code = 401
    mock_resp.text = "Unauthorized API key"
    mock_post.return_value = mock_resp

    snapshot = {"symbol": "AAPL", "date": "2026-07-26", "close_price": 187.8}
    with pytest.raises(RuntimeError, match="OpenRouter API HTTP 401 Error"):
        call_openrouter_api(snapshot, "openrouter/free", api_key="sk-or-v1-test-key")


@patch("requests.post")
def test_call_openrouter_api_success(mock_post):
    """Verify successful OpenRouter API call and response extraction."""
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.json.return_value = {
        "choices": [
            {
                "message": {
                    "content": "AAPL closed at $187.80, trading above its 20-day moving average."
                }
            }
        ]
    }
    mock_post.return_value = mock_resp

    snapshot = {
        "symbol": "AAPL",
        "date": "2026-07-26",
        "close_price": 187.8,
        "daily_return_pct": 1.5,
        "ma_20d": 180.0,
        "volatility_20d": 0.02,
        "signal": "GOLDEN_CROSS_BULLISH",
    }
    res = call_openrouter_api(snapshot, "openrouter/free", api_key="sk-or-v1-test-key")
    assert "AAPL closed at $187.80" in res


@patch("src.ai.explanation_service.get_db_connection")
@patch("src.ai.explanation_service.init_explanations_table")
@patch("src.ai.explanation_service.check_cached_explanation", return_value=None)
@patch("src.ai.explanation_service.fetch_snapshot_records")
def test_generate_explanations_strict_llm_fails_without_key(
    mock_fetch, _mock_cache, _mock_init, mock_conn
):
    mock_conn.return_value = ("duckdb", MagicMock())
    mock_fetch.return_value = [{"symbol": "AAPL", "date": "2026-07-26", "close_price": 187.8}]

    with patch.dict(
        "os.environ",
        {"AI_EXPLANATION_MODE": "llm", "OPENROUTER_API_KEY": ""},
        clear=False,
    ):
        with pytest.raises(ValueError, match="OPENROUTER_API_KEY is missing"):
            generate_explanations(symbol="AAPL", allow_partial_success=False)


@patch("src.ai.explanation_service.save_cached_explanation")
@patch("src.ai.explanation_service.get_db_connection")
@patch("src.ai.explanation_service.init_explanations_table")
@patch("src.ai.explanation_service.check_cached_explanation", return_value=None)
@patch("src.ai.explanation_service.fetch_snapshot_records")
def test_generate_explanations_auto_mode_tags_rule_based_fallback(
    mock_fetch, _mock_cache, _mock_init, mock_conn, _mock_save
):
    mock_conn.return_value = ("duckdb", MagicMock())
    mock_fetch.return_value = [{"symbol": "AAPL", "date": "2026-07-26", "close_price": 187.8}]

    with patch.dict(
        "os.environ",
        {"AI_EXPLANATION_MODE": "auto", "OPENROUTER_API_KEY": ""},
        clear=False,
    ):
        summary = generate_explanations(symbol="AAPL", allow_partial_success=False)

    assert summary["generated_count"] == 1
    assert summary["results"][0]["source"] == "rule_based"
