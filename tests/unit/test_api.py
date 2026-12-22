"""Unit test suite for FastAPI REST API endpoints strictly targeting PostgreSQL backend."""

import datetime
import pytest
from unittest.mock import MagicMock, patch
from fastapi.testclient import TestClient
from src.api.main import app

client = TestClient(app)

MOCK_SNAPSHOT_RECORD = {
    "symbol": "AAPL",
    "date": datetime.date(2026, 7, 25),
    "open_price": 180.0,
    "high_price": 185.0,
    "low_price": 178.0,
    "close_price": 182.5,
    "volume": 50000000,
    "daily_return_pct": 1.25,
    "ma_7d": 181.0,
    "ma_20d": 179.5,
    "volatility_20d": 0.015,
    "signal": "BULLISH_CROSSOVER",
    "updated_at": datetime.datetime(2026, 7, 25, 12, 0, 0),
}


@pytest.fixture(autouse=True)
def mock_postgres_db():
    """Autouse fixture to mock get_postgres_connection for API unit tests."""
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    last_sql = []

    def mock_execute(sql, params=None):
        last_sql.append(str(sql))

    def mock_fetchone():
        if last_sql and "COUNT" in last_sql[-1]:
            return {"cnt": 1}
        if last_sql and "NONEXISTENT_TICKER_XYZ" in last_sql[-1]:
            return None
        return MOCK_SNAPSHOT_RECORD

    def mock_fetchall():
        return [MOCK_SNAPSHOT_RECORD]

    mock_cur.execute.side_effect = mock_execute
    mock_cur.fetchone.side_effect = mock_fetchone
    mock_cur.fetchall.side_effect = mock_fetchall
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    with patch("src.api.services.query_service.get_postgres_connection", return_value=mock_conn):
        yield mock_conn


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
        assert first["symbol"] == "AAPL"
        assert first["close_price"] == 182.5


def test_api_get_single_snapshot_success():
    """Test GET /api/v1/snapshot/{symbol} for existing ticker AAPL."""
    response = client.get("/api/v1/snapshot/AAPL")
    assert response.status_code == 200
    payload = response.json()
    assert payload["symbol"] == "AAPL"
    assert payload["close_price"] == 182.5


def test_api_get_single_snapshot_lowercase():
    """Test case-insensitivity: GET /api/v1/snapshot/aapl."""
    response = client.get("/api/v1/snapshot/aapl")
    assert response.status_code == 200
    payload = response.json()
    assert payload["symbol"] == "AAPL"


def test_api_get_single_snapshot_not_found():
    """Test 404 response for unknown ticker symbol."""
    with patch("src.api.routes.snapshot.fetch_snapshot_by_symbol", return_value=(None, "postgres")):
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


def test_api_database_disconnection_error():
    """Test HTTP 503 error is explicitly displayed when PostgreSQL connection fails."""
    with patch("src.api.services.query_service.get_postgres_connection") as mock_get_conn:
        from fastapi import HTTPException
        mock_get_conn.side_effect = HTTPException(
            status_code=503,
            detail="Database Connection Error: Connection refused by database host",
        )
        response = client.get("/api/v1/snapshot")
        assert response.status_code == 503
        payload = response.json()
        assert "detail" in payload
        assert "Database Connection Error" in payload["detail"]


def test_api_duckdb_backend_serves_real_duckdb(tmp_path):
    """Test API_DATA_BACKEND=duckdb serves real rows from DuckDB without Postgres."""
    import duckdb

    db_path = tmp_path / "api_test.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute(
        """
        CREATE TABLE fct_stock_snapshot (
            symbol VARCHAR PRIMARY KEY,
            date DATE,
            close_price DOUBLE,
            open_price DOUBLE,
            high_price DOUBLE,
            low_price DOUBLE,
            volume BIGINT,
            daily_return_pct DOUBLE,
            ma_7d DOUBLE,
            ma_20d DOUBLE,
            ma_50d DOUBLE,
            volatility_20d DOUBLE,
            signal VARCHAR,
            fifty_two_week_high DOUBLE,
            fifty_two_week_low DOUBLE
        );
        INSERT INTO fct_stock_snapshot VALUES (
            'NVDA', DATE '2026-12-01', 142.5, 140.0, 144.0, 139.5, 40000000,
            1.78, 140.2, 138.0, 132.0, 0.025, 'GOLDEN_CROSS_BULLISH', 150.0, 95.0
        );
        """
    )
    conn.close()

    with patch.dict(
        "os.environ",
        {"API_DATA_BACKEND": "duckdb", "DUCKDB_PATH": str(db_path)},
        clear=False,
    ):
        health = client.get("/api/v1/health")
        assert health.status_code == 200
        assert health.json()["backend"] == "duckdb"

        snap = client.get("/api/v1/snapshot/NVDA")
        assert snap.status_code == 200
        assert snap.json()["symbol"] == "NVDA"
        assert snap.json()["close_price"] == 142.5

        sig = client.get("/api/v1/signals")
        assert sig.status_code == 200
        assert sig.json()["backend"] == "duckdb"
        assert sig.json()["total"] == 1
