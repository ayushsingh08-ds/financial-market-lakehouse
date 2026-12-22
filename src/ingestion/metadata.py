"""Metadata and audit tracking module using DuckDB.

Manages pipeline execution state, run tracking, and watermark timestamps in
metadata/pipeline.duckdb. Ensures transactional safety and updates high-watermark
timestamps exclusively upon successful run completion.
"""

from datetime import datetime
from pathlib import Path
from typing import Optional
import duckdb

from src.common.config import settings
from src.common.logger import get_logger
from src.common.storage import ensure_directory

logger = get_logger(__name__)


def get_db_connection(db_path: Optional[Path] = None) -> duckdb.DuckDBPyConnection:
    """Establish connection to DuckDB metadata store and initialize tables.

    Args:
        db_path: Path to DuckDB database file. Defaults to settings.DUCKDB_PATH.

    Returns:
        duckdb.DuckDBPyConnection: Open DuckDB connection instance.
    """
    target_path = db_path or settings.DUCKDB_PATH
    ensure_directory(target_path.parent)

    conn = duckdb.connect(str(target_path))
    init_tables(conn)
    return conn


def init_tables(conn: duckdb.DuckDBPyConnection) -> None:
    """Create metadata and audit tables if they do not exist.

    Args:
        conn: Open DuckDB connection.
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline_metadata (
            pipeline_name VARCHAR PRIMARY KEY,
            last_processed_timestamp TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline_audit (
            run_id VARCHAR PRIMARY KEY,
            pipeline_name VARCHAR NOT NULL,
            start_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            end_time TIMESTAMP,
            status VARCHAR NOT NULL,
            rows_ingested BIGINT DEFAULT 0,
            error_message VARCHAR,
            notes VARCHAR
        );
        """
    )


def get_last_processed(pipeline_name: str, db_path: Optional[Path] = None) -> Optional[datetime]:
    """Retrieve the high-watermark last processed timestamp for a pipeline.

    Args:
        pipeline_name: Unique identifier for the pipeline.
        db_path: Optional custom path to DuckDB database.

    Returns:
        Optional[datetime]: Last processed timestamp or None if no prior run exists.
    """
    conn = get_db_connection(db_path)
    try:
        result = conn.execute(
            "SELECT last_processed_timestamp FROM pipeline_metadata WHERE pipeline_name = ?",
            [pipeline_name],
        ).fetchone()
        timestamp = result[0] if result and result[0] is not None else None
        logger.info(f"Retrieved last_processed timestamp for '{pipeline_name}': {timestamp}")
        return timestamp
    finally:
        conn.close()


def start_run(run_id: str, pipeline_name: str, db_path: Optional[Path] = None) -> None:
    """Record the start of a pipeline run in the audit log.

    Args:
        run_id: Unique execution identifier (e.g. Airflow run_id or UUID).
        pipeline_name: Unique identifier for the pipeline.
        db_path: Optional custom path to DuckDB database.
    """
    conn = get_db_connection(db_path)
    try:
        conn.execute("BEGIN TRANSACTION")
        conn.execute(
            """
            INSERT INTO pipeline_audit (run_id, pipeline_name, start_time, status)
            VALUES (?, ?, ?, 'RUNNING')
            ON CONFLICT (run_id) DO UPDATE SET
                start_time = EXCLUDED.start_time,
                status = EXCLUDED.status
            """,
            [run_id, pipeline_name, datetime.now()],
        )
        conn.execute("COMMIT")
        logger.info(f"Started pipeline run [id={run_id}, pipeline={pipeline_name}]")
    except Exception as e:
        conn.execute("ROLLBACK")
        logger.error(f"Failed to record start_run [id={run_id}]: {str(e)}")
        raise e
    finally:
        conn.close()


def complete_run(
    run_id: str,
    pipeline_name: str,
    last_processed_timestamp: Optional[datetime],
    rows_ingested: int,
    status: str = "SUCCESS",
    notes: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> None:
    """Record successful completion of a pipeline run and update watermark timestamp.

    Updates pipeline_metadata.last_processed_timestamp strictly within a database
    transaction upon success, and skips advancing the watermark when
    last_processed_timestamp is None (e.g., an empty run with no new records).

    Args:
        run_id: Unique execution identifier.
        pipeline_name: Unique identifier for the pipeline.
        last_processed_timestamp: High-watermark timestamp processed in this run,
            or None to leave the existing watermark unchanged.
        rows_ingested: Total count of records ingested/processed.
        status: Final run status string (defaults to 'SUCCESS').
        notes: Optional informational notes or context.
        db_path: Optional custom path to DuckDB database.
    """
    conn = get_db_connection(db_path)
    try:
        conn.execute("BEGIN TRANSACTION")

        # 1. Update pipeline audit record
        conn.execute(
            """
            UPDATE pipeline_audit
            SET end_time = ?,
                status = ?,
                rows_ingested = ?,
                notes = ?
            WHERE run_id = ?
            """,
            [datetime.now(), status, rows_ingested, notes, run_id],
        )

        # 2. Update or insert pipeline metadata watermark timestamp only when non-null
        if last_processed_timestamp is not None:
            conn.execute(
                """
                INSERT INTO pipeline_metadata (pipeline_name, last_processed_timestamp, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT (pipeline_name) DO UPDATE SET
                    last_processed_timestamp = EXCLUDED.last_processed_timestamp,
                    updated_at = EXCLUDED.updated_at
                """,
                [pipeline_name, last_processed_timestamp, datetime.now()],
            )

        conn.execute("COMMIT")
        logger.info(
            f"Successfully completed run [id={run_id}, pipeline={pipeline_name}, "
            f"rows={rows_ingested}, watermark={last_processed_timestamp}]"
        )
    except Exception as e:
        conn.execute("ROLLBACK")
        logger.error(f"Failed to complete_run [id={run_id}]: {str(e)}")
        raise e
    finally:
        conn.close()


def fail_run(
    run_id: str,
    pipeline_name: str,
    error_message: str,
    db_path: Optional[Path] = None,
) -> None:
    """Record a pipeline run failure in the audit log.

    Note: pipeline_metadata is explicitly NOT updated on failure to maintain watermark integrity.

    Args:
        run_id: Unique execution identifier.
        pipeline_name: Unique identifier for the pipeline.
        error_message: Error context or traceback summary.
        db_path: Optional custom path to DuckDB database.
    """
    conn = get_db_connection(db_path)
    try:
        conn.execute("BEGIN TRANSACTION")
        conn.execute(
            """
            UPDATE pipeline_audit
            SET end_time = ?,
                status = 'FAILED',
                error_message = ?
            WHERE run_id = ?
            """,
            [datetime.now(), error_message, run_id],
        )
        conn.execute("COMMIT")
        logger.warning(f"Recorded failed run [id={run_id}, pipeline={pipeline_name}, error={error_message}]")
    except Exception as e:
        conn.execute("ROLLBACK")
        logger.error(f"Failed to record fail_run [id={run_id}]: {str(e)}")
        raise e
    finally:
        conn.close()
