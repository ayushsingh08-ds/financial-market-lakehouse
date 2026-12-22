"""Bronze to Silver layer transformation pipeline.

Reads raw Bronze JSON payloads, enforces canonical schemas and UTC timestamp normalization,
deduplicates records by (symbol, date) keeping the latest ingestion_timestamp,
executes Great Expectations contract checks, and writes partitioned Parquet to Silver storage.
"""

import uuid
from pathlib import Path
from typing import Any, Dict, Optional, Tuple
import pandas as pd

from src.common.logger import get_logger
from src.common.schemas import (
    COL_DATE,
    COL_INGESTION_TIMESTAMP,
    COL_SYMBOL,
    validate_market_data_schema,
)
from src.transformations.parquet_writer import write_silver_parquet_partitions
from src.validation.ge_runner import load_latest_bronze_batch, run_validation
from src.validation.quarantine import split_valid_and_quarantine, write_quarantine_records

logger = get_logger(__name__)


def transform_bronze_records(df_raw: pd.DataFrame) -> Tuple[pd.DataFrame, Dict[str, int]]:
    """Clean, normalize, and deduplicate raw Bronze market DataFrame.

    Deduplicates records by (symbol, date) taking the latest ingestion_timestamp.
    Stores ingestion_timestamp as a UTC datetime64 dtype in Silver Parquet.

    Args:
        df_raw: Raw DataFrame loaded from Bronze JSON batches.

    Returns:
        Tuple[pd.DataFrame, Dict[str, int]]: Cleaned Silver DataFrame and statistics dict.

    Raises:
        ValueError: If input DataFrame is empty or fails canonical schema validation.
    """
    if df_raw.empty:
        raise ValueError("Cannot transform empty Bronze DataFrame.")

    input_rows = len(df_raw)
    logger.info(f"Starting Bronze-to-Silver transformation on {input_rows} raw records.")

    # 1. Enforce canonical schema & type coercion
    df_validated = validate_market_data_schema(df_raw)

    # 2. Normalize timestamps to proper UTC datetime dtype
    df_validated[COL_INGESTION_TIMESTAMP] = pd.to_datetime(
        df_validated[COL_INGESTION_TIMESTAMP], utc=True
    )
    df_validated[COL_DATE] = pd.to_datetime(df_validated[COL_DATE]).dt.strftime("%Y-%m-%d")

    # 3. Deduplicate by (symbol, date) keeping the record with latest ingestion_timestamp
    df_sorted = df_validated.sort_values(
        by=[COL_SYMBOL, COL_DATE, COL_INGESTION_TIMESTAMP], ascending=[True, True, True]
    )
    df_dedup = df_sorted.drop_duplicates(subset=[COL_SYMBOL, COL_DATE], keep="last").copy()

    output_rows = len(df_dedup)
    duplicates_removed = input_rows - output_rows

    logger.info(
        f"Transformation stats: Input={input_rows} | Output={output_rows} | "
        f"Duplicates Removed={duplicates_removed}"
    )

    stats = {
        "input_rows": input_rows,
        "output_rows": output_rows,
        "duplicates_removed": duplicates_removed,
    }

    return df_dedup, stats


def run_bronze_to_silver_pipeline(
    bronze_dir: Optional[Path] = None,
    silver_dir: Optional[Path] = None,
    quarantine_dir: Optional[Path] = None,
    batch_id: Optional[str] = None,
    batch_date: Optional[str] = None,
    skip_validation: bool = False,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """Execute end-to-end Bronze-to-Silver transformation pipeline with DLQ quarantine.

    Args:
        bronze_dir: Optional Bronze input directory path.
        silver_dir: Optional Silver output directory path.
        quarantine_dir: Optional DLQ quarantine directory path.
        batch_id: Optional batch execution identifier.
        batch_date: Optional YYYY-MM-DD partition scope for Bronze reads.
        skip_validation: If True, skips Great Expectations gate (e.g. when already validated).

    Returns:
        Tuple[pd.DataFrame, Dict[str, Any]]: Transformed Silver DataFrame and execution summary.
    """
    execution_id = batch_id or f"batch_{uuid.uuid4().hex[:8]}"
    logger.info(f"Executing Bronze-to-Silver transformation pipeline [batch_id={execution_id}]")

    # 1. Read raw Bronze batch records (scoped when batch_date is provided)
    df_raw = load_latest_bronze_batch(bronze_dir=bronze_dir, batch_date=batch_date)

    # 2. Isolate malformed records to quarantine DLQ before promoting clean rows
    df_valid, df_quarantine = split_valid_and_quarantine(df_raw)
    quarantined_rows = write_quarantine_records(
        df_quarantine,
        quarantine_dir=quarantine_dir,
        batch_id=execution_id,
    )

    if df_valid.empty:
        raise ValueError(
            f"All {quarantined_rows} Bronze record(s) failed row-level checks and were quarantined."
        )

    # 3. Clean, normalize, and deduplicate valid records
    df_silver, stats = transform_bronze_records(df_valid)

    # 4. Perform data contract validation checks before writing (unless caller already ran them)
    if not skip_validation:
        logger.info("Executing pre-write data quality validation suite...")
        run_validation(df=df_silver)

    # 5. Write partitioned Parquet to Silver storage
    partitions_written = write_silver_parquet_partitions(
        df=df_silver,
        silver_dir=silver_dir,
        batch_id=execution_id,
    )

    pipeline_summary = {
        "batch_id": execution_id,
        "status": "SUCCESS",
        "input_rows": len(df_raw),
        "quarantined_rows": quarantined_rows,
        "output_rows": stats["output_rows"],
        "duplicates_removed": stats["duplicates_removed"],
        "partition_files_written": partitions_written,
    }

    logger.info(
        f"Successfully completed Bronze-to-Silver pipeline [batch_id={execution_id}, "
        f"output_rows={stats['output_rows']}, quarantined={quarantined_rows}, "
        f"partitions={partitions_written}]"
    )

    return df_silver, pipeline_summary


if __name__ == "__main__":
    run_bronze_to_silver_pipeline()
