# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold Analytics Marts, SCD Type 2 & Time Travel
# MAGIC Builds Gold Delta tables (`fct_daily_metrics`, `agg_monthly_summary`, `fct_stock_snapshot`)
# MAGIC and maintains `dim_symbols` as a Slowly Changing Dimension Type 2 (SCD2) using SHA-256 hash
# MAGIC change detection.

# COMMAND ----------

dbutils.widgets.text("silver_table_path", "/Volumes/main/market_lakehouse/delta/silver", "Delta Silver Table Path")
dbutils.widgets.text("gold_root_path", "/Volumes/main/market_lakehouse/delta/gold", "Delta Gold Root Path")

silver_table_path = dbutils.widgets.get("silver_table_path")
gold_root_path = dbutils.widgets.get("gold_root_path")

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

df_silver = spark.read.format("delta").load(silver_table_path)

w_ord = Window.partitionBy("symbol").orderBy("date")
df_daily = (
    df_silver.withColumn("prev_close", F.lag("close", 1).over(w_ord))
    .withColumn(
        "daily_return",
        F.when(
            F.col("prev_close").isNotNull() & (F.col("prev_close") != 0),
            (F.col("close") - F.col("prev_close")) / F.col("prev_close"),
        ),
    )
    .withColumn("ma_7d", F.avg("close").over(w_ord.rowsBetween(-6, 0)))
    .withColumn("ma_20d", F.avg("close").over(w_ord.rowsBetween(-19, 0)))
    .withColumn("ma_50d", F.avg("close").over(w_ord.rowsBetween(-49, 0)))
    .withColumn("volatility_20d", F.stddev_samp("daily_return").over(w_ord.rowsBetween(-19, 0)))
    .withColumn("fifty_two_week_high", F.max("high").over(w_ord.rowsBetween(-251, 0)))
    .withColumn("fifty_two_week_low", F.min("low").over(w_ord.rowsBetween(-251, 0)))
    .drop("prev_close")
)

df_daily.write.format("delta").mode("overwrite").save(f"{gold_root_path}/fct_daily_metrics")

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
df_monthly.write.format("delta").mode("overwrite").save(f"{gold_root_path}/agg_monthly_summary")

w_latest = Window.partitionBy("symbol").orderBy(F.col("date").desc())
df_snapshot = df_daily.withColumn("_rn", F.row_number().over(w_latest)).filter(F.col("_rn") == 1).drop("_rn")
df_snapshot.write.format("delta").mode("overwrite").save(f"{gold_root_path}/fct_stock_snapshot")

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 2 Dimension (`dim_symbols`)

# COMMAND ----------

dim_path = f"{gold_root_path}/dim_symbols"
now_col = F.current_timestamp()

staged_dim = (
    df_silver.groupBy("symbol")
    .agg(F.max("source").alias("source"))
    .withColumn("sector", F.lit("TECHNOLOGY"))
    .withColumn("exchange", F.lit("NASDAQ"))
    .withColumn("is_active", F.lit(True))
    .withColumn(
        "row_hash",
        F.sha2(
            F.concat_ws("||", F.col("source"), F.col("sector"), F.col("exchange"), F.col("is_active").cast("string")),
            256,
        ),
    )
)

if not DeltaTable.isDeltaTable(spark, dim_path):
    (
        staged_dim.withColumn("effective_from", now_col)
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .write.format("delta")
        .mode("overwrite")
        .save(dim_path)
    )
else:
    dim_tbl = DeltaTable.forPath(spark, dim_path)
    existing_curr = (
        dim_tbl.toDF()
        .filter(F.col("is_current") == F.lit(True))
        .select(F.col("symbol").alias("e_symbol"), F.col("row_hash").alias("e_hash"))
    )
    changed_or_new = (
        staged_dim.join(existing_curr, staged_dim.symbol == existing_curr.e_symbol, "left")
        .filter(F.col("e_symbol").isNull() | (F.col("row_hash") != F.col("e_hash")))
        .drop("e_symbol", "e_hash")
    )
    if not changed_or_new.isEmpty():
        merge_df = changed_or_new.withColumn("merge_key", F.col("symbol")).unionByName(
            changed_or_new.withColumn("merge_key", F.lit(None).cast("string"))
        )
        (
            dim_tbl.alias("target")
            .merge(merge_df.alias("source"), "target.symbol = source.merge_key AND target.is_current = true")
            .whenMatchedUpdate(
                condition="target.row_hash <> source.row_hash",
                set={"effective_to": now_col, "is_current": F.lit(False)},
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

display(spark.read.format("delta").load(dim_path))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Time Travel & Snapshot Preview

# COMMAND ----------

display(spark.read.format("delta").load(f"{gold_root_path}/fct_stock_snapshot").orderBy("symbol"))
display(spark.read.format("delta").option("versionAsOf", 0).load(silver_table_path).limit(10))
