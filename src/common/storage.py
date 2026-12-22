"""Storage utility module for the Financial Market Lakehouse.

Handles directory creation, partition path generation (year=YYYY/month=MM/day=DD),
local read/write operations for JSON and Parquet structured data, and automated
S3/MinIO bucket synchronization.
"""

import json
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, Union
import boto3
from botocore.config import Config
import pandas as pd

from src.common.config import settings
from src.common.logger import get_logger

logger = get_logger(__name__)


def ensure_directory(path: Path) -> Path:
    """Ensure target directory path exists.

    Args:
        path: Path object for directory to create.

    Returns:
        Path: Created or verified Path object.
    """
    path.mkdir(parents=True, exist_ok=True)
    return path


def build_partition_path(base_dir: Path, date_val: Union[datetime, date, str]) -> Path:
    """Build Hive-style partition directory path (year=YYYY/month=MM/day=DD).

    Args:
        base_dir: Root storage directory (e.g. bronze or silver dir).
        date_val: Date object or string in YYYY-MM-DD format.

    Returns:
        Path: Partitioned directory Path object.
    """
    if isinstance(date_val, str):
        parsed_date = datetime.strptime(date_val[:10], "%Y-%m-%d")
    elif isinstance(date_val, datetime):
        parsed_date = date_val
    elif isinstance(date_val, date):
        parsed_date = datetime.combine(date_val, datetime.min.time())
    else:
        raise ValueError(f"Invalid date_val type: {type(date_val)}. Expected str, date, or datetime.")

    year_str = f"year={parsed_date.strftime('%Y')}"
    month_str = f"month={parsed_date.strftime('%m')}"
    day_str = f"day={parsed_date.strftime('%d')}"

    partition_path = base_dir / year_str / month_str / day_str
    return ensure_directory(partition_path)


_s3_client = None


def _get_s3_client():
    """Return a lazily initialized S3/MinIO client with short failover timeouts."""
    global _s3_client
    if _s3_client is None:
        _s3_client = boto3.client(
            "s3",
            endpoint_url=settings.MINIO_ENDPOINT,
            aws_access_key_id=settings.MINIO_ROOT_USER,
            aws_secret_access_key=settings.MINIO_ROOT_PASSWORD,
            config=Config(connect_timeout=2, read_timeout=5, retries={"max_attempts": 1}),
        )
    return _s3_client


def upload_to_minio(local_path: Path) -> bool:
    """Upload a local storage file to the MinIO S3 object storage bucket when USE_MINIO is enabled.

    Args:
        local_path: Path object pointing to local storage file.

    Returns:
        bool: True if uploaded successfully, False if disabled or failed.
    """
    if not settings.USE_MINIO:
        return False

    try:
        root_dir = settings.STORAGE_DIR.resolve()
        abs_local = local_path.resolve()

        if root_dir in abs_local.parents or abs_local == root_dir:
            s3_key = str(abs_local.relative_to(root_dir)).replace("\\", "/")
        else:
            s3_key = local_path.name

        _get_s3_client().upload_file(str(local_path), settings.MINIO_BUCKET_NAME, s3_key)
        logger.info(
            f"MinIO: Uploaded '{local_path.name}' to bucket '{settings.MINIO_BUCKET_NAME}/{s3_key}'."
        )
        return True
    except Exception as err:
        logger.warning(f"MinIO upload failed for '{local_path}': {err}")
        return False


def write_json(data: Union[Dict[str, Any], list], file_path: Path) -> Path:
    """Write dictionary or list to JSON file and sync to MinIO bucket.

    Args:
        data: Python dictionary or list to serialize.
        file_path: Target JSON file path.

    Returns:
        Path: Written file path.
    """
    ensure_directory(file_path.parent)
    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, default=str)
    logger.info(f"Successfully saved JSON to {file_path}")

    # Auto-upload to MinIO bucket
    upload_to_minio(file_path)
    return file_path


def read_json(file_path: Path) -> Union[Dict[str, Any], list]:
    """Read JSON file into dictionary or list.

    Args:
        file_path: Path to target JSON file.

    Returns:
        Union[Dict[str, Any], list]: Deserialized JSON data.
    """
    if not file_path.exists():
        raise FileNotFoundError(f"JSON file not found at {file_path}")
    with open(file_path, "r", encoding="utf-8") as f:
        return json.load(f)


def write_parquet(df: pd.DataFrame, file_path: Path) -> Path:
    """Write pandas DataFrame to Parquet file and sync to MinIO bucket.

    Args:
        df: Input pandas DataFrame.
        file_path: Target Parquet file path.

    Returns:
        Path: Written file path.
    """
    ensure_directory(file_path.parent)
    df.to_parquet(file_path, index=False, engine="pyarrow")
    logger.info(f"Successfully saved {len(df)} rows to Parquet at {file_path}")

    # Auto-upload to MinIO bucket
    upload_to_minio(file_path)
    return file_path


def read_parquet(file_path: Path) -> pd.DataFrame:
    """Read Parquet file into pandas DataFrame.

    Args:
        file_path: Path to target Parquet file.

    Returns:
        pd.DataFrame: Loaded DataFrame.
    """
    if not file_path.exists():
        raise FileNotFoundError(f"Parquet file not found at {file_path}")
    return pd.read_parquet(file_path, engine="pyarrow")
