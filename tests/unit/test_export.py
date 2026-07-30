"""Unit test suite for PostgreSQL exporter module."""

import pytest
import duckdb
from pathlib import Path
from src.export.publish_to_postgres import publish_gold_marts, SUPPORTED_TABLES


@pytest.fixture
def temp_duckdb(tmp_path):
    """Fixture providing a temporary DuckDB database populated with Gold test tables."""
    db_file = tmp_path / "pipeline.duckdb"
    conn = duckdb.connect(str(db_file))
    conn.execute("CREATE TABLE fct_stock_snapshot (symbol VARCHAR, date DATE);")
    conn.execute("CREATE TABLE agg_monthly_summary (symbol VARCHAR, month DATE);")
    conn.close()
    return db_file


def test_publish_gold_marts_dry_run(temp_duckdb):
    """Verify publish_gold_marts dry-run mode returns preview summary metrics."""
    res = publish_gold_marts(target_table="all", dry_run=True, db_path=temp_duckdb)
    assert res.get("status") == "SUCCESS_DRY_RUN"
    assert "tables" in res
    for tbl in SUPPORTED_TABLES:
        assert tbl in res["tables"]
        assert res["tables"][tbl]["source_rows_read"] >= 0
        assert res["tables"][tbl]["rows_inserted"] == 0


def test_publish_gold_marts_unsupported_table():
    """Verify ValueError is raised for invalid table names."""
    with pytest.raises(ValueError, match="Unsupported table"):
        publish_gold_marts(target_table="invalid_table_name", dry_run=True)


def test_publish_gold_marts_invalid_db_path(tmp_path):
    """Verify FileNotFoundError is raised if DuckDB database file is missing."""
    invalid_path = tmp_path / "non_existent.duckdb"
    with pytest.raises(FileNotFoundError, match="DuckDB database file not found"):
        publish_gold_marts(target_table="all", db_path=invalid_path, dry_run=True)
