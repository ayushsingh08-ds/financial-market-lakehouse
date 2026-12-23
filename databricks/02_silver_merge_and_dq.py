# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver MERGE, Data Quality & Optimization
# MAGIC Deduplicates Bronze market records on `(symbol, date)`, routes row-level contract violations
# MAGIC to the Delta Quarantine table, performs an idempotent Delta `MERGE INTO` upsert with schema
# MAGIC evolution (`autoMerge`), and compacts files with `OPTIMIZE ... ZORDER BY (symbol, date)`.

# COMMAND ----------

dbutils.widgets.text("bronze_table_path", "/Volumes/main/market_lakehouse/delta/bronze", "Delta Bronze Table Path")
dbutils.widgets.text("silver_table_path", "/Volumes/main/market_lakehouse/delta/silver", "Delta Silver Table Path")
dbutils.widgets.text("quarantine_table_path", "/Volumes/main/market_lakehouse/delta/quarantine", "Delta DLQ Quarantine Path")

bronze_table_path = dbutils.widgets.get("bronze_table_path")
silver_table_path = dbutils.widgets.get("silver_table_path")
quarantine_table_path = dbutils.widgets.get("quarantine_table_path")

spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, TimestampType

df_bronze = spark.read.format("delta").load(bronze_table_path)

df_typed = (
    df_bronze.withColumn("date", F.to_date(F.col("date"), "yyyy-MM-dd").cast(DateType()))
    .withColumn("ingestion_timestamp", F.to_timestamp(F.col("ingestion_timestamp")).cast(TimestampType()))
    .withColumn("year", F.year(F.col("date")))
    .withColumn("month", F.month(F.col("date")))
)

dq_errors = F.array_remove(
    F.array(
        F.when(F.col("symbol").isNull() | (F.trim(F.col("symbol")) == ""), F.lit("null_or_empty_symbol")),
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

annotated = df_typed.withColumn("_dq_errors", dq_errors)
valid_df = annotated.filter(F.size("_dq_errors") == 0).drop("_dq_errors")
quarantine_df = (
    annotated.filter(F.size("_dq_errors") > 0)
    .withColumn("error_reasons", F.concat_ws(";", F.col("_dq_errors")))
    .drop("_dq_errors")
    .withColumn("quarantined_at", F.current_timestamp())
)

quarantined_count = quarantine_df.count()
if quarantined_count > 0:
    quarantine_df.write.format("delta").mode("append").option("mergeSchema", "true").save(quarantine_table_path)

w_dedup = Window.partitionBy("symbol", "date").orderBy(F.col("ingestion_timestamp").desc_nulls_last())
df_dedup = valid_df.withColumn("_rn", F.row_number().over(w_dedup)).filter(F.col("_rn") == 1).drop("_rn")

# COMMAND ----------

if not DeltaTable.isDeltaTable(spark, silver_table_path):
    (
        df_dedup.write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .partitionBy("year", "month")
        .save(silver_table_path)
    )
else:
    silver_tbl = DeltaTable.forPath(spark, silver_table_path)
    (
        silver_tbl.alias("target")
        .merge(
            df_dedup.alias("source"),
            "target.symbol = source.symbol AND target.date = source.date",
        )
        .whenMatchedUpdateAll(condition="source.ingestion_timestamp >= target.ingestion_timestamp")
        .whenNotMatchedInsertAll()
        .execute()
    )

# Compact small files & co-locate by (symbol, date)
DeltaTable.forPath(spark, silver_table_path).optimize().executeZOrderBy(["symbol", "date"])
print(f"Silver MERGE + OPTIMIZE complete | quarantined={quarantined_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Delta Transaction Log History (`DESCRIBE HISTORY`)
# MAGIC Screenshot this output for `docs/screenshots/delta-history.png`.

# COMMAND ----------

display(
    DeltaTable.forPath(spark, silver_table_path)
    .history(10)
    .select("version", "timestamp", "operation", "operationMetrics")
)
