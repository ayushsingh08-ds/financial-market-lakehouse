# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze Ingestion (Financial Market Lakehouse)
# MAGIC Reads raw immutable market data JSON files from a Unity Catalog Volume / DBFS / S3 path
# MAGIC using an explicit `StructType` schema and `PERMISSIVE` mode, routing corrupt records to a
# MAGIC Delta Dead Letter Queue (DLQ).

# COMMAND ----------

dbutils.widgets.text("raw_input_path", "/Volumes/main/market_lakehouse/raw/bronze/*/*/*/*.json", "Raw Bronze JSON Path")
dbutils.widgets.text("bronze_table_path", "/Volumes/main/market_lakehouse/delta/bronze", "Delta Bronze Table Path")
dbutils.widgets.text("quarantine_table_path", "/Volumes/main/market_lakehouse/delta/quarantine", "Delta DLQ Quarantine Path")
dbutils.widgets.text("run_id", "databricks_manual", "Workflow Run ID")

raw_input_path = dbutils.widgets.get("raw_input_path")
bronze_table_path = dbutils.widgets.get("bronze_table_path")
quarantine_table_path = dbutils.widgets.get("quarantine_table_path")
run_id = dbutils.widgets.get("run_id")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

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

df_raw = (
    spark.read.schema(BRONZE_MARKET_SCHEMA)
    .option("mode", "PERMISSIVE")
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .option("multiLine", "true")
    .json(raw_input_path)
    .withColumn("batch_id", F.lit(run_id))
    .withColumn("bronze_loaded_at", F.current_timestamp())
)

# COMMAND ----------

corrupt_df = df_raw.filter(F.col("_corrupt_record").isNotNull()).withColumn(
    "error_reasons", F.lit("corrupt_json_record")
)
clean_df = df_raw.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")

corrupt_count = corrupt_df.count()
clean_count = clean_df.count()

if corrupt_count > 0:
    (
        corrupt_df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(quarantine_table_path)
    )

if clean_count > 0:
    (
        clean_df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(bronze_table_path)
    )

print(f"Bronze ingestion complete | run_id={run_id} | clean={clean_count} | corrupt_dlq={corrupt_count}")
dbutils.jobs.taskValues.set(key="bronze_clean_rows", value=clean_count)
dbutils.jobs.taskValues.set(key="bronze_corrupt_rows", value=corrupt_count)
