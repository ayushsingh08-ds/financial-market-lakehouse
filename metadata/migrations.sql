-- ==============================================================================
-- FINANCIAL MARKET LAKEHOUSE METADATA MIGRATIONS (DUCKDB)
-- ==============================================================================

CREATE TABLE IF NOT EXISTS pipeline_metadata (
    pipeline_name VARCHAR PRIMARY KEY,
    last_processed_timestamp TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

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
