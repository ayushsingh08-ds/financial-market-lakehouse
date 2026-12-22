"""Reusable SparkSession factory configured for Delta Lake and optional MinIO/S3A."""

import os
from typing import Optional

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def build_spark_session(
    app_name: str = "FinancialMarketLakehouse",
    master: Optional[str] = None,
    enable_s3a: Optional[bool] = None,
    shuffle_partitions: int = 4,
) -> SparkSession:
    """Create or return a local/cluster SparkSession configured for Delta Lake.

    Configures:
    - `DeltaSparkSessionExtension` and `DeltaCatalog` for ACID Delta tables.
    - UTC session timezone for deterministic financial date/timestamp handling.
    - Optional S3A settings for MinIO object storage when `USE_MINIO=true`.
    """
    spark_master = master or os.getenv("SPARK_MASTER", "local[*]")
    use_s3a = (
        enable_s3a
        if enable_s3a is not None
        else os.getenv("USE_MINIO", "false").lower() in ("1", "true", "yes")
    )

    builder = (
        SparkSession.builder.appName(app_name)
        .master(spark_master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.ui.enabled", "false")
    )

    if use_s3a:
        endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
        access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
        secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.access.key", access_key)
            .config("spark.hadoop.fs.s3a.secret.key", secret_key)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config(
                "spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem",
            )
        )

    return configure_spark_with_delta_pip(builder).getOrCreate()
