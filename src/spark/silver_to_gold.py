"""PySpark Silver-to-Gold Delta Lake pipeline with Window metrics and SCD Type 2 dim_symbols."""

from typing import Dict, Optional

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.common.config import settings
from src.common.logger import get_logger

logger = get_logger(__name__)


def build_daily_metrics(df_silver: DataFrame) -> DataFrame:
    """Compute daily returns, moving averages (7/20/50d), 20d volatility, and 52w high/low."""
    w_ord = Window.partitionBy("symbol").orderBy("date")
    w_7 = w_ord.rowsBetween(-6, 0)
    w_20 = w_ord.rowsBetween(-19, 0)
    w_50 = w_ord.rowsBetween(-49, 0)
    w_252 = w_ord.rowsBetween(-251, 0)

    df = df_silver.withColumn("prev_close", F.lag("close", 1).over(w_ord))
    df = df.withColumn(
        "daily_return",
        F.when(
            F.col("prev_close").isNotNull() & (F.col("prev_close") != 0),
            (F.col("close") - F.col("prev_close")) / F.col("prev_close"),
        ),
    )
    df = (
        df.withColumn("ma_7d", F.avg("close").over(w_7))
        .withColumn("ma_20d", F.avg("close").over(w_20))
        .withColumn("ma_50d", F.avg("close").over(w_50))
        .withColumn("volatility_20d", F.stddev_samp("daily_return").over(w_20))
        .withColumn("fifty_two_week_high", F.max("high").over(w_252))
        .withColumn("fifty_two_week_low", F.min("low").over(w_252))
    )
    df = (
        df.withColumn("prev_ma_7d", F.lag("ma_7d", 1).over(w_ord))
        .withColumn("prev_ma_20d", F.lag("ma_20d", 1).over(w_ord))
        .withColumn(
            "signal",
            F.when(
                (F.col("prev_ma_7d") <= F.col("prev_ma_20d"))
                & (F.col("ma_7d") > F.col("ma_20d")),
                F.lit("GOLDEN_CROSS_BULLISH"),
            )
            .when(
                (F.col("prev_ma_7d") >= F.col("prev_ma_20d"))
                & (F.col("ma_7d") < F.col("ma_20d")),
                F.lit("DEATH_CROSS_BEARISH"),
            )
            .otherwise(F.lit("NEUTRAL")),
        )
    )
    return df.drop("prev_close", "prev_ma_7d", "prev_ma_20d")


def merge_scd2_dim_symbols(
    spark: SparkSession,
    incoming_dim_df: DataFrame,
    target_dim_path: str,
) -> int:
    """Apply SCD Type 2 merge to `dim_symbols` tracking attribute history with hash comparison.

    Tracks changes to `(source, sector, exchange, is_active)` per `symbol`:
    - Unchanged current rows are left intact.
    - Changed attributes close the old row (`is_current = false`, `effective_to = now`)
      and insert a new active version (`is_current = true`, `effective_to = NULL`).
    - New symbols are inserted with `is_current = true`.
    """
    now_col = F.current_timestamp()
    staged = incoming_dim_df.withColumn(
        "row_hash",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce(F.col("source"), F.lit("")),
                F.coalesce(F.col("sector"), F.lit("UNKNOWN")),
                F.coalesce(F.col("exchange"), F.lit("UNKNOWN")),
                F.coalesce(F.col("is_active").cast("string"), F.lit("true")),
            ),
            256,
        ),
    )

    if not DeltaTable.isDeltaTable(spark, target_dim_path):
        initial = (
            staged.withColumn("effective_from", now_col)
            .withColumn("effective_to", F.lit(None).cast("timestamp"))
            .withColumn("is_current", F.lit(True))
        )
        initial.write.format("delta").mode("overwrite").save(target_dim_path)
        return initial.count()

    dim_tbl = DeltaTable.forPath(spark, target_dim_path)
    existing_current = (
        dim_tbl.toDF()
        .filter(F.col("is_current") == F.lit(True))
        .select(F.col("symbol").alias("e_symbol"), F.col("row_hash").alias("e_hash"))
    )

    # Rows that are either brand-new symbols OR have a changed attribute hash
    changed_or_new = (
        staged.join(existing_current, staged.symbol == existing_current.e_symbol, "left")
        .filter(
            F.col("e_symbol").isNull() | (F.col("row_hash") != F.col("e_hash"))
        )
        .drop("e_symbol", "e_hash")
    )

    if changed_or_new.isEmpty():
        return dim_tbl.toDF().count()

    # Standard Delta SCD2 two-branch merge pattern:
    # - `merge_key = symbol` matches & expires changed current rows
    # - `merge_key = NULL` forces insert of the new version row
    updates_to_expire = changed_or_new.withColumn("merge_key", F.col("symbol"))
    rows_to_insert = changed_or_new.withColumn("merge_key", F.lit(None).cast("string"))
    staged_merge = updates_to_expire.unionByName(rows_to_insert)

    (
        dim_tbl.alias("target")
        .merge(
            staged_merge.alias("source"),
            "target.symbol = source.merge_key AND target.is_current = true",
        )
        .whenMatchedUpdate(
            condition="target.row_hash <> source.row_hash",
            set={
                "effective_to": now_col,
                "is_current": F.lit(False),
            },
        )
        .whenNotMatchedInsert(
            condition="source.merge_key IS NULL",
            values={
                "symbol": "source.symbol",
                "source": "source.source",
                "sector": "source.sector",
                "exchange": "source.exchange",
                "is_active": "source.is_active",
                "row_hash": "source.row_hash",
                "effective_from": now_col,
                "effective_to": F.lit(None).cast("timestamp"),
                "is_current": F.lit(True),
            },
        )
        .execute()
    )
    return dim_tbl.toDF().count()


def run_silver_to_gold(
    spark: SparkSession,
    delta_silver_path: Optional[str] = None,
    delta_gold_root: Optional[str] = None,
) -> Dict[str, int]:
    """Build Gold Delta marts (`fct_daily_metrics`, `agg_monthly_summary`, `fct_stock_snapshot`, `dim_symbols`)."""
    src_silver = delta_silver_path or str(settings.STORAGE_DIR / "delta" / "silver")
    gold_root = delta_gold_root or str(settings.STORAGE_DIR / "delta" / "gold")

    df_silver = spark.read.format("delta").load(src_silver)
    df_daily = build_daily_metrics(df_silver)

    daily_path = f"{gold_root}/fct_daily_metrics"
    df_daily.write.format("delta").mode("overwrite").save(daily_path)

    df_monthly = (
        df_daily.withColumn("month_start", F.trunc("date", "month"))
        .groupBy("symbol", "month_start")
        .agg(
            F.min("date").alias("min_trading_date"),
            F.max("date").alias("max_trading_date"),
            F.max("high").alias("monthly_high"),
            F.min("low").alias("monthly_low"),
            F.avg("close").alias("avg_closing_price"),
            F.avg("daily_return").alias("avg_daily_return"),
            F.sum("volume").alias("total_monthly_volume"),
            F.countDistinct("date").alias("trading_days_count"),
        )
    )
    monthly_path = f"{gold_root}/agg_monthly_summary"
    df_monthly.write.format("delta").mode("overwrite").save(monthly_path)

    w_latest = Window.partitionBy("symbol").orderBy(F.col("date").desc())
    df_snapshot = (
        df_daily.withColumn("_rn", F.row_number().over(w_latest))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    snapshot_path = f"{gold_root}/fct_stock_snapshot"
    df_snapshot.write.format("delta").mode("overwrite").save(snapshot_path)

    dim_incoming = (
        df_silver.groupBy("symbol")
        .agg(F.max("source").alias("source"))
        .withColumn("sector", F.lit("TECHNOLOGY"))
        .withColumn("exchange", F.lit("NASDAQ"))
        .withColumn("is_active", F.lit(True))
    )
    dim_rows = merge_scd2_dim_symbols(spark, dim_incoming, f"{gold_root}/dim_symbols")

    summary = {
        "fct_daily_metrics": df_daily.count(),
        "agg_monthly_summary": df_monthly.count(),
        "fct_stock_snapshot": df_snapshot.count(),
        "dim_symbols": dim_rows,
    }
    logger.info(f"Delta Gold build complete: {summary}")
    return summary


if __name__ == "__main__":
    from src.spark.session import build_spark_session

    spark_session = build_spark_session("SilverToGoldDelta")
    try:
        run_silver_to_gold(spark_session)
    finally:
        spark_session.stop()
