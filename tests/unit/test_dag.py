"""Unit test for Airflow market_pipeline DAG structure and syntax validation."""

import pytest


def test_market_pipeline_dag_import():
    """Verify that market_pipeline DAG loads cleanly without syntax or import errors."""
    try:
        from airflow.models import DagBag
    except ImportError:
        pytest.skip("apache-airflow package not installed in local environment")

    dagbag = DagBag(dag_folder="airflow/dags", include_examples=False)
    assert len(dagbag.import_errors) == 0, f"DAG import errors: {dagbag.import_errors}"

    dag = dagbag.get_dag("market_pipeline")
    assert dag is not None
    assert len(dag.tasks) == 8

    expected_tasks = [
        "decide_first_run",
        "yfinance_backfill",
        "alpha_vantage_incremental",
        "great_expectations_validate",
        "bronze_to_silver_transform",
        "dbt_run",
        "dbt_test",
        "update_metadata_success",
    ]
    for task_id in expected_tasks:
        assert dag.has_task(task_id)
