"""Unit test for Airflow market_pipeline DAG structure and syntax validation."""

import pytest


def test_market_pipeline_dag_structure():
    """Verify that market_pipeline DAG loads cleanly and contains all expected tasks."""
    try:
        from airflow.models import DagBag
    except ImportError:
        pytest.skip("apache-airflow package not installed in local environment")

    dagbag = DagBag(dag_folder="airflow/dags", include_examples=False)
    assert len(dagbag.import_errors) == 0, f"DAG import errors: {dagbag.import_errors}"

    dag = dagbag.get_dag("market_pipeline")
    assert dag is not None
    assert len(dag.tasks) == 10

    expected_tasks = [
        "decide_first_run",
        "yfinance_backfill",
        "alpha_vantage_incremental",
        "ge_data_validation",
        "bronze_to_silver",
        "dbt_gold_run",
        "dbt_gold_test",
        "publish_to_postgres",
        "generate_ai_explanations",
        "update_metadata_success",
    ]
    for task_id in expected_tasks:
        assert dag.has_task(task_id)

    # Verify task topology sequence
    assert "ge_data_validation" in dag.get_task("yfinance_backfill").downstream_task_ids
    assert "ge_data_validation" in dag.get_task("alpha_vantage_incremental").downstream_task_ids
    assert "bronze_to_silver" in dag.get_task("ge_data_validation").downstream_task_ids
    assert "dbt_gold_run" in dag.get_task("bronze_to_silver").downstream_task_ids
    assert "dbt_gold_test" in dag.get_task("dbt_gold_run").downstream_task_ids
    assert "publish_to_postgres" in dag.get_task("dbt_gold_test").downstream_task_ids
    assert "generate_ai_explanations" in dag.get_task("publish_to_postgres").downstream_task_ids
    assert "update_metadata_success" in dag.get_task("generate_ai_explanations").downstream_task_ids
