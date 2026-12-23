"""PySpark Bronze ingestion with explicit StructType schema and _corrupt_record DLQ routing."""

from pathlib import Path
from typing import Dict, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.common.config import settings
from src.common.logger import get_logger

logger = get_logger(__name__)

# Explicit Bronze schema prevents costly inferSchema passes and catches malformed records
# via PERMISSIVE mode + _corrupt_record instead of silently dropping or crashing.
BRONZE_MARKET_SCHEMA = StructType(
    [
        StructField("symbol", StringType(), True),
        StructField("date", StringType(), True),
        StructField("open", DoubleType(), True),
        StructField("high", DoubleType(), True),
        StructField("low", DoubleType(), True),
        StructField("close", DoubleType(), True),
        StructField("volume", LongType(), True),
        StructField("ingestion_timestamp", StringType(), True),
        StructField("source", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)


def read_bronze_json(
    spark: SparkSession,
    bronze_input_path: str,
    multi_line: bool = True,
) -> DataFrame:
    """Read raw Bronze JSON files using explicit StructType and PERMISSIVE mode."""
    return (
        spark.read.schema(BRONZE_MARKET_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("multiLine", str(multi_line).lower())
        .json(bronze_input_path)
    )


def ingest_bronze_to_delta(
    spark: SparkSession,
    bronze_input_path: Optional[str] = None,
    delta_bronze_path: Optional[str] = None,
    delta_quarantine_path: Optional[str] = None,
    batch_id: str = "manual_spark_bronze",
    multi_line: bool = True,
) -> Dict[str, int]:
    """Ingest raw Bronze JSON into a Delta Bronze table, routing corrupt rows to Delta DLQ."""
    input_path = bronze_input_path or str(settings.BRONZE_DIR / "*/*/*/*.json")
    target_bronze = delta_bronze_path or str(settings.STORAGE_DIR / "delta" / "bronze")
    target_quarantine = delta_quarantine_path or str(settings.STORAGE_DIR / "delta" / "quarantine")

    df_raw = read_bronze_json(spark, input_path, multi_line=multi_line)
    df_tagged = (
        df_raw.withColumn("batch_id", F.lit(batch_id))
        .withColumn("bronze_loaded_at", F.current_timestamp())
    )

    corrupt_df = df_tagged.filter(F.col("_corrupt_record").isNotNull()).withColumn(
        "error_reasons", F.lit("corrupt_json_record")
    )
    clean_raw_df = df_tagged.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")

    corrupt_count = corrupt_df.count()
    clean_count = clean_raw_df.count()

    if corrupt_count > 0:
        logger.warning(
            f"Routing {corrupt_count} corrupt JSON record(s) to Delta DLQ '{target_quarantine}'."
        )
        (
            corrupt_df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(target_quarantine)
        )

    if clean_count > 0:
        (
            clean_raw_df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(target_bronze)
        )

    logger.info(
        f"Spark Bronze ingestion complete [batch_id={batch_id}, "
        f"clean={clean_count}, corrupt_quarantined={corrupt_count}]."
    )
    return {
        "clean_rows": clean_count,
        "corrupt_rows": corrupt_count,
    }


def silver_cast_exprs(df: DataFrame) -> DataFrame:
    """Cast Bronze string date/timestamp fields to typed DateType and UTC TimestampType."""
    return (
        df.withColumn("date", F.to_date(F.col("date"), "yyyy-MM-dd").cast(DateType()))
        .withColumn(
            "ingestion_timestamp",
            F.to_timestamp(F.col("ingestion_timestamp")).cast(TimestampType()),
        )
    )


if __name__ == "__main__":
    from src.spark.session import build_spark_session

    spark_session = build_spark_session("BronzeIngestDelta")
    try:
        Path(settings.STORAGE_DIR / "delta").mkdir(parents=True, exist_ok=True)
        ingest_bronze_to_delta(spark_session)
    finally:
        spark_session.stop()
