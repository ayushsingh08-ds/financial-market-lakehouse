"""Delta Lake maintenance utilities: OPTIMIZE/ZORDER, VACUUM, DESCRIBE HISTORY, and Time Travel."""

import argparse
from typing import Dict, List, Optional

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from src.common.config import settings
from src.common.logger import get_logger

logger = get_logger(__name__)


def optimize_and_zorder(
    spark: SparkSession,
    table_path: str,
    zorder_cols: Optional[List[str]] = None,
) -> Dict[str, str]:
    """Compact small Parquet files and optionally co-locate rows via Z-ORDER."""
    tbl = DeltaTable.forPath(spark, table_path)
    if zorder_cols:
        tbl.optimize().executeZOrderBy(zorder_cols)
        logger.info(f"Executed OPTIMIZE + ZORDER BY {zorder_cols} on '{table_path}'.")
        return {"table": table_path, "action": f"OPTIMIZE ZORDER BY {zorder_cols}"}
    tbl.optimize().executeCompaction()
    logger.info(f"Executed OPTIMIZE compaction on '{table_path}'.")
    return {"table": table_path, "action": "OPTIMIZE COMPACTION"}


def vacuum_table(
    spark: SparkSession,
    table_path: str,
    retention_hours: float = 168.0,
) -> None:
    """Remove obsolete unreferenced Parquet files older than retention_hours (default 7 days)."""
    tbl = DeltaTable.forPath(spark, table_path)
    tbl.vacuum(retentionHours=retention_hours)
    logger.info(f"Executed VACUUM (retention={retention_hours}h) on '{table_path}'.")


def get_table_history(spark: SparkSession, table_path: str, limit: int = 10) -> DataFrame:
    """Return Delta transaction log history (`DESCRIBE HISTORY`) for auditability."""
    tbl = DeltaTable.forPath(spark, table_path)
    return tbl.history(limit)


def read_time_travel(spark: SparkSession, table_path: str, version: int) -> DataFrame:
    """Query a historical snapshot of a Delta table using `versionAsOf`."""
    return spark.read.format("delta").option("versionAsOf", version).load(table_path)


def main():
    parser = argparse.ArgumentParser(description="Delta Lake maintenance CLI for Silver/Gold tables.")
    parser.add_argument(
        "--table-path",
        type=str,
        default=str(settings.STORAGE_DIR / "delta" / "silver"),
        help="Path to Delta table directory",
    )
    parser.add_argument("--optimize", action="store_true", help="Run OPTIMIZE ZORDER BY symbol, date")
    parser.add_argument("--vacuum", action="store_true", help="Run VACUUM (168h default retention)")
    parser.add_argument("--show-history", action="store_true", help="Print DESCRIBE HISTORY table")
    parser.add_argument("--version", type=int, default=None, help="Read snapshot at versionAsOf")
    args = parser.parse_args()

    from src.spark.session import build_spark_session

    spark_session = build_spark_session("DeltaMaintenance")
    try:
        if args.optimize:
            optimize_and_zorder(spark_session, args.table_path, zorder_cols=["symbol", "date"])
        if args.vacuum:
            vacuum_table(spark_session, args.table_path)
        if args.show_history:
            get_table_history(spark_session, args.table_path).select(
                "version", "timestamp", "operation", "operationMetrics"
            ).show(truncate=False)
        if args.version is not None:
            read_time_travel(spark_session, args.table_path, args.version).show(20, truncate=False)
    finally:
        spark_session.stop()


if __name__ == "__main__":
    main()
