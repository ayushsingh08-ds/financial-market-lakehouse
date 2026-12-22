"""Unit tests for PySpark + Delta Lake Medallion pipeline (Task 3).

Covers:
1. Explicit StructType Bronze ingestion & `_corrupt_record` Delta DLQ routing.
2. Silver `MERGE INTO` idempotency and newer-timestamp upsert semantics.
3. Delta schema evolution (`adj_close` added via `autoMerge`).
4. Gold SCD Type 2 `dim_symbols` history tracking.
5. Delta Lake time travel (`versionAsOf=0`) and `DESCRIBE HISTORY`.
"""

import json
import pytest

pyspark = pytest.importorskip("pyspark")
delta = pytest.importorskip("delta")

from pyspark.sql import functions as F  # noqa: E402

from src.spark.bronze_ingest import ingest_bronze_to_delta  # noqa: E402
from src.spark.bronze_to_silver import merge_bronze_to_silver  # noqa: E402
from src.spark.delta_maintenance import get_table_history, read_time_travel  # noqa: E402
from src.spark.session import build_spark_session  # noqa: E402
from src.spark.silver_to_gold import merge_scd2_dim_symbols, run_silver_to_gold  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = build_spark_session(
        app_name="TestFinancialLakehouseDelta",
        master="local[2]",
        enable_s3a=False,
        shuffle_partitions=2,
    )
    yield session
    session.stop()


def test_bronze_ingest_routes_corrupt_json_to_dlq(spark, tmp_path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    good_file = raw_dir / "good.json"
    bad_file = raw_dir / "bad.json"

    good_file.write_text(
        json.dumps(
            {
                "symbol": "AAPL",
                "date": "2024-01-02",
                "open": 180.0,
                "high": 182.0,
                "low": 179.0,
                "close": 181.5,
                "volume": 50000000,
                "ingestion_timestamp": "2024-01-02T16:00:00Z",
                "source": "yfinance",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    bad_file.write_text("{not valid json at all\n", encoding="utf-8")

    bronze_delta = str(tmp_path / "delta" / "bronze")
    quarantine_delta = str(tmp_path / "delta" / "quarantine")

    stats = ingest_bronze_to_delta(
        spark,
        bronze_input_path=str(raw_dir / "*.json"),
        delta_bronze_path=bronze_delta,
        delta_quarantine_path=quarantine_delta,
        batch_id="t_bronze_1",
        multi_line=False,
    )

    assert stats["clean_rows"] == 1
    assert stats["corrupt_rows"] == 1
    assert spark.read.format("delta").load(bronze_delta).count() == 1
    assert spark.read.format("delta").load(quarantine_delta).count() == 1


def test_silver_merge_idempotency_schema_evolution_and_time_travel(spark, tmp_path):
    silver_delta = str(tmp_path / "delta" / "silver")
    quarantine_delta = str(tmp_path / "delta" / "quarantine")

    batch_1 = spark.createDataFrame(
        [
            (
                "AAPL", "2024-01-02", 180.0, 182.0, 179.0, 181.0, 100000,
                "2024-01-02T16:00:00Z", "yfinance",
            ),
            (
                "BAD", "2024-01-02", 10.0, 5.0, 8.0, -1.0, 100,  # high < low, close <= 0
                "2024-01-02T16:00:00Z", "yfinance",
            ),
        ],
        [
            "symbol", "date", "open", "high", "low", "close", "volume",
            "ingestion_timestamp", "source",
        ],
    )
    res_1 = merge_bronze_to_silver(
        spark,
        delta_silver_path=silver_delta,
        delta_quarantine_path=quarantine_delta,
        input_df=batch_1,
    )
    assert res_1["silver_rows"] == 1
    assert res_1["quarantined_rows"] == 1

    # Re-run exact same batch -> idempotent (still 1 row)
    res_dup = merge_bronze_to_silver(
        spark,
        delta_silver_path=silver_delta,
        delta_quarantine_path=quarantine_delta,
        input_df=batch_1.filter(F.col("symbol") == "AAPL"),
    )
    assert res_dup["silver_rows"] == 1

    # Batch 2: newer timestamp + evolved schema column (`adj_close`)
    batch_2 = spark.createDataFrame(
        [
            (
                "AAPL", "2024-01-02", 180.0, 183.0, 179.0, 182.5, 110000,
                "2024-01-03T16:00:00Z", "alpha_vantage", 182.25,
            ),
            (
                "MSFT", "2024-01-02", 370.0, 375.0, 369.0, 374.0, 200000,
                "2024-01-03T16:00:00Z", "alpha_vantage", 373.50,
            ),
        ],
        [
            "symbol", "date", "open", "high", "low", "close", "volume",
            "ingestion_timestamp", "source", "adj_close",
        ],
    )
    res_2 = merge_bronze_to_silver(
        spark,
        delta_silver_path=silver_delta,
        delta_quarantine_path=quarantine_delta,
        input_df=batch_2,
    )
    assert res_2["silver_rows"] == 2

    current = spark.read.format("delta").load(silver_delta)
    assert "adj_close" in current.columns
    aapl_now = current.filter(F.col("symbol") == "AAPL").first()
    assert aapl_now["close"] == 182.5
    assert aapl_now["adj_close"] == 182.25

    # Time travel back to version 0 sees pre-update close price (181.0)
    v0 = read_time_travel(spark, silver_delta, version=0)
    assert v0.filter(F.col("symbol") == "AAPL").first()["close"] == 181.0

    # History contains CREATE/WRITE + MERGE entries
    history = get_table_history(spark, silver_delta)
    assert history.count() >= 3

    # Build Gold marts from Silver
    gold_root = str(tmp_path / "delta" / "gold")
    gold_summary = run_silver_to_gold(spark, delta_silver_path=silver_delta, delta_gold_root=gold_root)
    assert gold_summary["fct_daily_metrics"] == 2
    assert gold_summary["fct_stock_snapshot"] == 2
    assert gold_summary["dim_symbols"] == 2


def test_scd2_dim_symbols_tracks_attribute_changes(spark, tmp_path):
    dim_path = str(tmp_path / "delta" / "dim_symbols")

    dim_v1 = spark.createDataFrame(
        [("AAPL", "yfinance", "TECHNOLOGY", "NASDAQ", True)],
        ["symbol", "source", "sector", "exchange", "is_active"],
    )
    assert merge_scd2_dim_symbols(spark, dim_v1, dim_path) == 1

    # Change sector/source for AAPL -> expires old row, inserts new current row
    dim_v2 = spark.createDataFrame(
        [("AAPL", "alpha_vantage", "CONSUMER_TECH", "NASDAQ", True)],
        ["symbol", "source", "sector", "exchange", "is_active"],
    )
    assert merge_scd2_dim_symbols(spark, dim_v2, dim_path) == 2

    df = spark.read.format("delta").load(dim_path)
    assert df.filter(F.col("is_current") == F.lit(False)).count() == 1
    current_row = df.filter(F.col("is_current") == F.lit(True)).first()
    assert current_row["source"] == "alpha_vantage"
    assert current_row["sector"] == "CONSUMER_TECH"
    assert current_row["effective_to"] is None
