"""PySpark Bronze-to-Silver Delta Lake pipeline with DQ quarantine, dedup, and MERGE INTO."""

from typing import Dict, Optional, Tuple

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.common.config import settings
from src.common.logger import get_logger
from src.spark.bronze_ingest import silver_cast_exprs

logger = get_logger(__name__)


def split_dq_valid_and_quarantine(df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Split typed market records into valid Silver candidates and DLQ quarantine rows."""
    errors = F.array_remove(
        F.array(
            F.when(
                F.col("symbol").isNull() | (F.trim(F.col("symbol")) == ""),
                F.lit("null_or_empty_symbol"),
            ),
            F.when(F.col("date").isNull(), F.lit("invalid_or_null_date")),
            F.when(F.col("open").isNull() | (F.col("open") <= 0), F.lit("non_positive_open")),
            F.when(F.col("high").isNull() | (F.col("high") <= 0), F.lit("non_positive_high")),
            F.when(F.col("low").isNull() | (F.col("low") <= 0), F.lit("non_positive_low")),
            F.when(F.col("close").isNull() | (F.col("close") <= 0), F.lit("non_positive_close")),
            F.when(F.col("volume").isNull() | (F.col("volume") < 0), F.lit("negative_volume")),
            F.when(F.col("high") < F.col("low"), F.lit("high_lt_low")),
        ),
        None,
    )
    annotated = df.withColumn("_dq_errors", errors)
    valid_df = annotated.filter(F.size(F.col("_dq_errors")) == 0).drop("_dq_errors")
    quarantine_df = (
        annotated.filter(F.size(F.col("_dq_errors")) > 0)
        .withColumn("error_reasons", F.concat_ws(";", F.col("_dq_errors")))
        .drop("_dq_errors")
    )
    return valid_df, quarantine_df


def deduplicate_latest(df: DataFrame) -> DataFrame:
    """Keep the single latest record per (symbol, date) ordered by ingestion_timestamp DESC."""
    w = Window.partitionBy("symbol", "date").orderBy(F.col("ingestion_timestamp").desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def merge_bronze_to_silver(
    spark: SparkSession,
    delta_bronze_path: Optional[str] = None,
    delta_silver_path: Optional[str] = None,
    delta_quarantine_path: Optional[str] = None,
    input_df: Optional[DataFrame] = None,
) -> Dict[str, int]:
    """Run Bronze -> Silver transformation using Delta MERGE INTO with schema evolution.

    Idempotency:
    - Keyed on `(symbol, date)`.
    - Updates an existing row only when the incoming `ingestion_timestamp` is newer
      (or equal with a changed payload via `autoMerge`).
    - New columns (e.g. `adj_close`, `dividend`) evolve seamlessly via schema auto-merge.
    """
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

    src_bronze = delta_bronze_path or str(settings.STORAGE_DIR / "delta" / "bronze")
    target_silver = delta_silver_path or str(settings.STORAGE_DIR / "delta" / "silver")
    target_quarantine = delta_quarantine_path or str(settings.STORAGE_DIR / "delta" / "quarantine")

    df_raw = input_df if input_df is not None else spark.read.format("delta").load(src_bronze)
    df_typed = silver_cast_exprs(df_raw).withColumn(
        "year", F.year(F.col("date"))
    ).withColumn(
        "month", F.month(F.col("date"))
    )

    df_valid, df_quarantine = split_dq_valid_and_quarantine(df_typed)
    quarantined_count = df_quarantine.count()
    if quarantined_count > 0:
        logger.warning(
            f"Quarantining {quarantined_count} invalid record(s) to '{target_quarantine}'."
        )
        (
            df_quarantine.withColumn("quarantined_at", F.current_timestamp())
            .write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(target_quarantine)
        )

    df_dedup = deduplicate_latest(df_valid)
    staged_count = df_dedup.count()

    if staged_count == 0:
        logger.info("No valid Silver records to merge.")
        return {"staged_rows": 0, "quarantined_rows": quarantined_count, "silver_rows": 0}

    if not DeltaTable.isDeltaTable(spark, target_silver):
        (
            df_dedup.write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
            .partitionBy("year", "month")
            .save(target_silver)
        )
    else:
        silver_tbl = DeltaTable.forPath(spark, target_silver)
        (
            silver_tbl.alias("target")
            .merge(
                df_dedup.alias("source"),
                "target.symbol = source.symbol AND target.date = source.date",
            )
            .whenMatchedUpdateAll(
                condition="source.ingestion_timestamp >= target.ingestion_timestamp"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    silver_count = spark.read.format("delta").load(target_silver).count()
    logger.info(
        f"Delta Silver MERGE complete [staged={staged_count}, "
        f"quarantined={quarantined_count}, total_silver={silver_count}]."
    )
    return {
        "staged_rows": staged_count,
        "quarantined_rows": quarantined_count,
        "silver_rows": silver_count,
    }


if __name__ == "__main__":
    from src.spark.session import build_spark_session

    spark_session = build_spark_session("BronzeToSilverDelta")
    try:
        merge_bronze_to_silver(spark_session)
    finally:
        spark_session.stop()
