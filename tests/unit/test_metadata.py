"""Unit tests for DuckDB metadata and audit tracking module."""

from datetime import datetime
import pytest
from src.ingestion.metadata import (
    complete_run,
    fail_run,
    get_db_connection,
    get_last_processed,
    start_run,
)


@pytest.fixture
def test_db(tmp_path):
    """Provide temporary DuckDB database path for isolated unit testing."""
    return tmp_path / "test_pipeline.duckdb"


def test_initial_get_last_processed(test_db):
    timestamp = get_last_processed("market_pipeline", db_path=test_db)
    assert timestamp is None


def test_pipeline_run_lifecycle_success(test_db):
    run_id = "run_101"
    pipeline = "market_pipeline"
    watermark = datetime(2024, 1, 15, 12, 0, 0)

    # 1. Start run
    start_run(run_id, pipeline, db_path=test_db)

    # Verify audit record is RUNNING
    conn = get_db_connection(test_db)
    res = conn.execute("SELECT status FROM pipeline_audit WHERE run_id = ?", [run_id]).fetchone()
    conn.close()
    assert res[0] == "RUNNING"

    # 2. Complete run
    complete_run(
        run_id=run_id,
        pipeline_name=pipeline,
        last_processed_timestamp=watermark,
        rows_ingested=500,
        db_path=test_db,
    )

    # Verify watermark updated in pipeline_metadata
    last_processed = get_last_processed(pipeline, db_path=test_db)
    assert last_processed == watermark

    # Verify audit status updated to SUCCESS
    conn = get_db_connection(test_db)
    res = conn.execute(
        "SELECT status, rows_ingested FROM pipeline_audit WHERE run_id = ?", [run_id]
    ).fetchone()
    conn.close()
    assert res[0] == "SUCCESS"
    assert res[1] == 500


def test_pipeline_run_lifecycle_failure(test_db):
    run_id = "run_102"
    pipeline = "market_pipeline"
    initial_watermark = datetime(2024, 1, 10, 0, 0, 0)

    # Pre-populate watermark
    complete_run(
        run_id="run_100",
        pipeline_name=pipeline,
        last_processed_timestamp=initial_watermark,
        rows_ingested=100,
        db_path=test_db,
    )

    # Start failed run
    start_run(run_id, pipeline, db_path=test_db)
    fail_run(run_id, pipeline, "API rate limit exceeded", db_path=test_db)

    # Verify watermark remained unchanged
    last_processed = get_last_processed(pipeline, db_path=test_db)
    assert last_processed == initial_watermark

    # Verify audit log recorded error message
    conn = get_db_connection(test_db)
    res = conn.execute(
        "SELECT status, error_message FROM pipeline_audit WHERE run_id = ?", [run_id]
    ).fetchone()
    conn.close()
    assert res[0] == "FAILED"
    assert res[1] == "API rate limit exceeded"


def test_complete_run_none_watermark_preserves_state(test_db):
    pipeline = "market_pipeline"
    start_run("run_empty_1", pipeline, db_path=test_db)
    complete_run(
        run_id="run_empty_1",
        pipeline_name=pipeline,
        last_processed_timestamp=None,
        rows_ingested=0,
        db_path=test_db,
    )
    assert get_last_processed(pipeline, db_path=test_db) is None

    initial_watermark = datetime(2024, 2, 1, 0, 0, 0)
    start_run("run_seed", pipeline, db_path=test_db)
    complete_run(
        run_id="run_seed",
        pipeline_name=pipeline,
        last_processed_timestamp=initial_watermark,
        rows_ingested=10,
        db_path=test_db,
    )

    start_run("run_empty_2", pipeline, db_path=test_db)
    complete_run(
        run_id="run_empty_2",
        pipeline_name=pipeline,
        last_processed_timestamp=None,
        rows_ingested=0,
        db_path=test_db,
    )
    assert get_last_processed(pipeline, db_path=test_db) == initial_watermark
