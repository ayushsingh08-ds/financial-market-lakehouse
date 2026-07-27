"""Unit test suite for FastAPI REST API endpoints strictly targeting PostgreSQL backend."""

import pytest
from unittest.mock import MagicMock, patch
from fastapi.testclient import TestClient
from src.api.main import app

client = TestClient(app)


def test_api_health_endpoint():
    """Test GET /api/v1/health status endpoint."""
    response = client.get("/api/v1/health")
    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "healthy"
    assert payload["backend"] == "postgres"
    assert payload["version"] == "1.0.0"


def test_api_get_all_snapshots():
    """Test GET /api/v1/snapshot list endpoint."""
    response = client.get("/api/v1/snapshot?limit=10")
    assert response.status_code == 200
    payload = response.json()
    assert "total" in payload
    assert payload["limit"] == 10
    assert payload["backend"] == "postgres"
    assert "data" in payload
    assert isinstance(payload["data"], list)
    if payload["total"] > 0:
        first = payload["data"][0]
        assert "symbol" in first
        assert "close_price" in first
        assert "signal" in first


def test_api_get_single_snapshot_success():
    """Test GET /api/v1/snapshot/{symbol} for existing ticker AAPL."""
    response = client.get("/api/v1/snapshot/AAPL")
    assert response.status_code == 200
    payload = response.json()
    assert payload["symbol"] == "AAPL"
    assert "close_price" in payload


def test_api_get_single_snapshot_lowercase():
    """Test case-insensitivity: GET /api/v1/snapshot/aapl."""
    response = client.get("/api/v1/snapshot/aapl")
    assert response.status_code == 200
    payload = response.json()
    assert payload["symbol"] == "AAPL"


def test_api_get_single_snapshot_not_found():
    """Test 404 response for unknown ticker symbol."""
    response = client.get("/api/v1/snapshot/NONEXISTENT_TICKER_XYZ")
    assert response.status_code == 404
    payload = response.json()
    assert "detail" in payload


def test_api_get_crossover_signals():
    """Test GET /api/v1/signals endpoint."""
    response = client.get("/api/v1/signals")
    assert response.status_code == 200
    payload = response.json()
    assert "total" in payload
    assert payload["backend"] == "postgres"
    assert "data" in payload
    assert isinstance(payload["data"], list)


@patch("psycopg2.connect")
def test_api_database_disconnection_error(mock_connect):
    """Test HTTP 503 error is explicitly displayed when PostgreSQL is disconnected."""
    mock_connect.side_effect = Exception("Connection refused by database host")
    response = client.get("/api/v1/snapshot")
    assert response.status_code == 503
    payload = response.json()
    assert "detail" in payload
    assert "Database Connection Error" in payload["detail"]
