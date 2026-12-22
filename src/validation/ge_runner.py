"""Great Expectations data quality runner module.

Loads raw Bronze layer JSON batches, runs the market data expectation suite,
logs formatted validation statistics, and halts pipeline execution on data contract violations.
"""

import argparse
import json
from pathlib import Path
from typing import Any, Dict, List, Optional
import great_expectations as ge
import pandas as pd

from src.common.config import settings
from src.common.logger import get_logger

logger = get_logger(__name__)

DEFAULT_SUITE_PATH: Path = (
    Path(__file__).resolve().parent / "expectations" / "market_data_suite.json"
)


def load_latest_bronze_batch(
    bronze_dir: Optional[Path] = None,
    batch_date: Optional[str] = None,
    batch_id: Optional[str] = None,
) -> pd.DataFrame:
    """Load raw JSON records from Bronze layer partition directories.

    Supports scoping to a specific partition date (`year=YYYY/month=MM/day=DD`)
    and/or `batch_id` filename token so incremental runs avoid re-scanning full
    historical storage. When neither filter is provided, scans all Bronze JSON files.

    Args:
        bronze_dir: Optional target Bronze directory. Defaults to settings.BRONZE_DIR.
        batch_date: Optional YYYY-MM-DD date string to scope partition lookup.
        batch_id: Optional batch identifier substring to match immutable batch files.

    Returns:
        pd.DataFrame: Combined DataFrame of Bronze layer records.

    Raises:
        FileNotFoundError: If no matching JSON data files are found under Bronze directory.
    """
    target_dir = bronze_dir or settings.BRONZE_DIR
    search_root = target_dir

    if batch_date:
        # Compute partition path without creating directories if missing
        parsed = pd.to_datetime(batch_date)
        candidate = (
            target_dir
            / f"year={parsed.strftime('%Y')}"
            / f"month={parsed.strftime('%m')}"
            / f"day={parsed.strftime('%d')}"
        )
        if not candidate.exists():
            raise FileNotFoundError(
                f"No Bronze partition directory found for date '{batch_date}' at {candidate}"
            )
        search_root = candidate

    pattern = f"*{batch_id}*.json" if batch_id else "*.json"
    json_files: List[Path] = sorted(list(search_root.rglob(pattern)))

    if not json_files:
        raise FileNotFoundError(
            f"No Bronze layer JSON files found under {search_root} matching '{pattern}'"
        )

    logger.info(
        f"Discovered {len(json_files)} Bronze JSON payload file(s) "
        f"[root={search_root}, pattern={pattern}]."
    )
    records: List[Dict[str, Any]] = []

    for file_path in json_files:
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    records.extend(data)
                elif isinstance(data, dict):
                    records.append(data)
        except Exception as err:
            logger.warning(f"Failed to read Bronze file '{file_path}': {err}")

    if not records:
        raise ValueError(f"No readable data records extracted from Bronze files in {search_root}")

    df = pd.DataFrame(records)
    logger.info(f"Successfully loaded {len(df)} records from Bronze storage.")
    return df


def run_validation(
    df: Optional[pd.DataFrame] = None,
    suite_path: Optional[Path] = None,
    bronze_dir: Optional[Path] = None,
    batch_date: Optional[str] = None,
    batch_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Execute Great Expectations suite against input market DataFrame or scoped Bronze batch.

    Args:
        df: Optional pandas DataFrame to validate. Loads Bronze batch if None.
        suite_path: Optional path to expectation suite JSON file.
        bronze_dir: Optional custom Bronze directory path.
        batch_date: Optional YYYY-MM-DD partition scope when loading from Bronze.
        batch_id: Optional batch token filter when loading from Bronze.

    Returns:
        Dict[str, Any]: Validation summary results dictionary.

    Raises:
        ValueError: If validation fails contract expectations.
    """
    data_to_validate = (
        df
        if df is not None
        else load_latest_bronze_batch(
            bronze_dir=bronze_dir, batch_date=batch_date, batch_id=batch_id
        )
    )

    if data_to_validate.empty:
        raise ValueError("Cannot run data quality validation on an empty DataFrame.")

    target_suite_path = suite_path or DEFAULT_SUITE_PATH
    if not target_suite_path.exists():
        raise FileNotFoundError(f"Expectation suite JSON file not found at {target_suite_path}")

    with open(target_suite_path, "r", encoding="utf-8") as f:
        suite_dict = json.load(f)

    # Wrap pandas DataFrame in Great Expectations dataset
    ge_dataset = ge.from_pandas(data_to_validate)

    # Run validation expectations against dataset
    validation_result = ge_dataset.validate(
        expectation_suite=suite_dict,
        catch_exceptions=True,
    )

    stats = validation_result.statistics
    evaluated_expectations = stats.get("evaluated_expectations", 0)
    successful_expectations = stats.get("successful_expectations", 0)
    unsuccessful_expectations = stats.get("unsuccessful_expectations", 0)
    success_percent = stats.get("success_percent", 0.0)

    summary = {
        "success": validation_result.success,
        "evaluated_expectations": evaluated_expectations,
        "successful_expectations": successful_expectations,
        "unsuccessful_expectations": unsuccessful_expectations,
        "success_percent": success_percent,
    }

    logger.info(
        f"Data Quality Validation Summary: Success={validation_result.success} | "
        f"Passed={successful_expectations}/{evaluated_expectations} ({success_percent:.1f}%)"
    )

    if not validation_result.success:
        failed_details = []
        for result in validation_result.results:
            if not result.success:
                failed_details.append(
                    f"Expectation '{result.expectation_config.expectation_type}' "
                    f"on kwargs {result.expectation_config.kwargs} failed."
                )

        failure_msg = "Data quality contract validation failed:\n" + "\n".join(failed_details)
        logger.error(failure_msg)
        raise ValueError(failure_msg)

    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Great Expectations contract checks on Bronze data.")
    parser.add_argument("--batch-date", type=str, default=None, help="Partition date YYYY-MM-DD")
    parser.add_argument("--batch-id", type=str, default=None, help="Batch ID token filter")
    args = parser.parse_args()
    run_validation(batch_date=args.batch_date, batch_id=args.batch_id)
