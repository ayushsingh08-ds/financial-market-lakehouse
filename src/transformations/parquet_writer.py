"""Parquet writer utility module for the Silver layer.

Writes cleaned, schema-validated pandas DataFrames as partitioned Parquet files
under storage/silver/year=YYYY/month=MM/day=DD/, ensuring directory safety and append-safe batch writing.
"""

import uuid
from pathlib import Path
from typing import Dict, List, Optional
import pandas as pd

from src.common.config import settings
from src.common.logger import get_logger
from src.common.schemas import COL_DATE
from src.common.storage import build_partition_path, ensure_directory, write_parquet

logger = get_logger(__name__)


def write_silver_parquet_partitions(
    df: pd.DataFrame,
    silver_dir: Optional[Path] = None,
    batch_id: Optional[str] = None,
) -> int:
    """Partition and write Silver layer DataFrame as Parquet files.

    Groups records by date to construct year=YYYY/month=MM/day=DD partition paths.
    Appends new batch Parquet files safely without overwriting existing batch files.

    Args:
        df: Cleaned canonical market DataFrame to write.
        silver_dir: Target Silver storage root directory. Defaults to settings.SILVER_DIR.
        batch_id: Optional batch execution identifier string.

    Returns:
        int: Number of partition Parquet files written.

    Raises:
        ValueError: If input DataFrame is empty.
    """
    if df.empty:
        raise ValueError("Cannot write empty DataFrame to Silver Parquet layer.")

    target_base = silver_dir or settings.SILVER_DIR
    ensure_directory(target_base)

    records_count = len(df)
    batch_identifier = batch_id or uuid.uuid4().hex[:8]
    saved_partitions = 0

    # Ensure date column is datetime for grouping
    date_series = pd.to_datetime(df[COL_DATE])
    date_groups = df.groupby(date_series.dt.strftime("%Y-%m-%d"))

    for date_str, group_df in date_groups:
        partition_dir = build_partition_path(target_base, date_str)
        
        # Batch-specific Parquet filename to enable append-safe daily batch writes
        file_path = partition_dir / f"silver_{date_str}_{batch_identifier}.parquet"

        write_parquet(group_df, file_path)
        saved_partitions += 1

    logger.info(
        f"Successfully wrote {records_count} rows across {saved_partitions} Parquet partitions "
        f"in Silver layer [batch_id={batch_identifier}]."
    )
    return saved_partitions
