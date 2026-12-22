"""Apache Airflow Orchestration DAG for Financial Market Lakehouse.

Orchestrates daily end-to-end market data ingestion, data quality validation,
Bronze-to-Silver Parquet transformations, dbt model builds and tests,
PostgreSQL Gold mart exports, AI explanation generation, and metadata updates.

Features:
- Dynamic Branching: Automatically detects first run (backfills 5y via yfinance) vs daily incremental (Alpha Vantage).
- Data Quality Circuit Breaker: Halts execution via Great Expectations before Silver layer write.
- Production Alerting & Metrics: Failure callbacks, SLA miss alerts, and Prometheus metric tracking.
- PostgreSQL Serving Sync: Automatically exports fct_stock_snapshot and agg_monthly_summary to PostgreSQL.
- AI Market Insights: Generates 1-2 sentence technical explanations for snapshot cards via OpenRouter.
"""

from datetime import datetime, timedelta
import subprocess
from typing import Any, Dict

from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from src.ai.explanation_service import generate_explanations
from src.common.config import settings
from src.common.logger import get_logger
from src.export.publish_to_postgres import publish_gold_marts
from src.ingestion.alpha_vantage_incremental import run_incremental
from src.ingestion.metadata import complete_run, get_last_processed
from src.ingestion.yfinance_backfill import run_backfill
from src.monitoring.alerts import send_pipeline_alert
from src.monitoring.metrics import (
    record_pipeline_duration,
    record_task_retry,
)
from src.transformations.bronze_to_silver import run_bronze_to_silver_pipeline
from src.validation.ge_runner import run_validation

logger = get_logger(__name__)

# --- Airflow Callbacks ---


def on_failure_callback(context: Dict[str, Any]) -> None:
    """Callback triggered automatically on task failure.

    Extracts execution context and dispatches alerts to Slack and SMTP channels.
    """
    dag_id = context.get("dag").dag_id if context.get("dag") else "market_pipeline"
    task_id = (
        context.get("task_instance").task_id
        if context.get("task_instance")
        else "unknown_task"
    )
    run_id = str(context.get("run_id", "unknown_run"))
    exception = str(context.get("exception", "No exception message available"))
    log_url = (
        context.get("task_instance").log_url
        if context.get("task_instance")
        else None
    )

    logger.error(f"Airflow Failure Callback: Task '{task_id}' failed in run '{run_id}'.")
    send_pipeline_alert(
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
        exception=exception,
        log_url=log_url,
    )


def on_retry_callback(context: Dict[str, Any]) -> None:
    """Callback triggered on task retries to record Prometheus metrics."""
    dag_id = context.get("dag").dag_id if context.get("dag") else "market_pipeline"
    task_id = (
        context.get("task_instance").task_id
        if context.get("task_instance")
        else "unknown_task"
    )
    record_task_retry(pipeline_name=dag_id, task_id=task_id)


def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_ti_list) -> None:
    """Callback triggered when DAG execution breaches SLA time limit."""
    dag_id = str(dag.dag_id)
    exception = f"SLA Breach: Tasks {task_list} missed configured SLA limit."
    logger.warning(f"Airflow SLA Miss Callback: {exception}")
    send_pipeline_alert(
        dag_id=dag_id,
        task_id="SLA_Miss_Monitor",
        run_id="sla_miss",
        exception=exception,
    )


# --- DAG Task Functions ---


def decide_first_run(**context) -> str:
    """Branch task checking if pipeline has executed previously.

    Returns:
        str: 'yfinance_backfill' if first run (no watermark), else 'alpha_vantage_incremental'.
    """
    pipeline_name = "market_pipeline"
    last_processed = get_last_processed(pipeline_name)

    if last_processed is None:
        logger.info("First pipeline run detected (no watermark). Routing to 'yfinance_backfill'.")
        return "yfinance_backfill"
    else:
        logger.info(
            f"Existing watermark found ({last_processed}). Routing to 'alpha_vantage_incremental'."
        )
        return "alpha_vantage_incremental"


def execute_yfinance_backfill(**context) -> int:
    """Task wrapper executing yfinance 5-year historical backfill."""
    run_id = str(context.get("run_id", "manual_backfill"))
    summary = run_backfill(run_id=run_id)
    return int(summary.get("total_rows", 0))


def execute_alpha_vantage_incremental(**context) -> int:
    """Task wrapper executing daily incremental Alpha Vantage ingestion."""
    run_id = str(context.get("run_id", "manual_incremental"))
    summary = run_incremental(run_id=run_id)
    return int(summary.get("total_rows", 0))


def execute_ge_validation(**context) -> None:
    """Task wrapper executing Great Expectations data quality checks on Bronze batch."""
    run_validation()


def execute_bronze_to_silver(**context) -> None:
    """Task wrapper executing Bronze-to-Silver transformation pipeline."""
    run_id = str(context.get("run_id", "manual_transform"))
    run_bronze_to_silver_pipeline(batch_id=run_id, skip_validation=False)


def execute_dbt_command(command: str) -> None:
    """Execute dbt command inside dbt project directory safely without shell interpolation."""
    dbt_dir = str(settings.BASE_DIR / "dbt")
    cmd = ["dbt", command, "--project-dir", dbt_dir, "--profiles-dir", dbt_dir]
    logger.info(f"Running dbt command: {' '.join(cmd)}")

    result = subprocess.run(cmd, shell=False, capture_output=True, text=True)
    if result.returncode != 0:
        logger.error(f"dbt {command} failed: {result.stderr}")
        raise RuntimeError(f"dbt {command} failed:\n{result.stderr}")
    logger.info(f"dbt {command} output:\n{result.stdout}")


def execute_dbt_run(**context) -> None:
    """Task wrapper building dbt Gold layer models."""
    execute_dbt_command("run")


def execute_dbt_test(**context) -> None:
    """Task wrapper running dbt SQL tests."""
    execute_dbt_command("test")


def execute_publish_to_postgres(**context) -> None:
    """Task wrapper publishing compiled Gold data marts from DuckDB to PostgreSQL."""
    logger.info("Executing task: publish_to_postgres")
    res = publish_gold_marts(target_table="all")
    logger.info(f"publish_to_postgres completed successfully: {res}")


def execute_generate_ai_explanations(**context) -> None:
    """Task wrapper generating AI technical market explanations for stock snapshot cards."""
    logger.info("Executing task: generate_ai_explanations")
    res = generate_explanations(symbol=None, force_refresh=False, allow_partial_success=False)
    logger.info(f"generate_ai_explanations completed successfully: {res}")


def execute_update_metadata_success(**context) -> None:
    """Task wrapper recording successful pipeline completion and high-watermark update."""
    pipeline_name = "market_pipeline"
    run_id = str(context.get("run_id", "manual_run"))
    execution_date = context.get("logical_date") or datetime.now()

    ti = context.get("ti")
    rows_ingested = 0
    if ti is not None:
        for upstream_task in ("yfinance_backfill", "alpha_vantage_incremental"):
            val = ti.xcom_pull(task_ids=upstream_task)
            if isinstance(val, (int, float)):
                rows_ingested += int(val)

    complete_run(
        run_id=run_id,
        pipeline_name=pipeline_name,
        last_processed_timestamp=execution_date,
        rows_ingested=rows_ingested,
        status="SUCCESS",
        notes=f"Full end-to-end pipeline run completed successfully ({rows_ingested} rows ingested).",
    )

    # Record Prometheus pipeline duration from actual DAG run start time (not data_interval_start)
    dag_run = context.get("dag_run")
    run_start = getattr(dag_run, "start_date", None) if dag_run is not None else None
    if run_start is not None:
        now_naive = datetime.utcnow()
        duration_sec = max(0.0, (now_naive - run_start.replace(tzinfo=None)).total_seconds())
        record_pipeline_duration(pipeline_name, duration_sec, status="success")


# --- Default DAG Arguments ---

default_args = {
    "owner": "staff_data_engineer",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure_callback,
    "on_retry_callback": on_retry_callback,
    "sla": timedelta(hours=2),
}


# --- DAG Definition ---

with DAG(
    dag_id="market_pipeline",
    default_args=default_args,
    description="Production-grade financial market lakehouse ingestion & transformation pipeline",
    schedule_interval="0 0 * * *",  # Daily at midnight UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    sla_miss_callback=sla_miss_callback,
    tags=["financial", "lakehouse", "market_data"],
) as dag:

    # 1. Branching decision task: checks watermark to route to backfill or incremental
    decide_first_run_task = BranchPythonOperator(
        task_id="decide_first_run",
        python_callable=decide_first_run,
    )

    # 2a. First run backfill task (yfinance 5y historical data)
    yfinance_backfill_task = PythonOperator(
        task_id="yfinance_backfill",
        python_callable=execute_yfinance_backfill,
    )

    # 2b. Daily incremental task (Alpha Vantage daily bar API)
    alpha_vantage_incremental_task = PythonOperator(
        task_id="alpha_vantage_incremental",
        python_callable=execute_alpha_vantage_incremental,
    )

    # 3. Data quality validation gate (Great Expectations validation on Bronze batch)
    ge_validate_task = PythonOperator(
        task_id="ge_data_validation",
        python_callable=execute_ge_validation,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # 4. Bronze-to-Silver Parquet transformation task
    bronze_to_silver_task = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=execute_bronze_to_silver,
    )

    # 5. dbt Gold layer model build task
    dbt_run_task = PythonOperator(
        task_id="dbt_gold_run",
        python_callable=execute_dbt_run,
    )

    # 6. dbt SQL test verification task
    dbt_test_task = PythonOperator(
        task_id="dbt_gold_test",
        python_callable=execute_dbt_test,
    )

    # 7. PostgreSQL Gold mart export task
    publish_postgres_task = PythonOperator(
        task_id="publish_to_postgres",
        python_callable=execute_publish_to_postgres,
    )

    # 8. AI market explanation generation task
    generate_ai_task = PythonOperator(
        task_id="generate_ai_explanations",
        python_callable=execute_generate_ai_explanations,
    )

    # 9. Metadata watermark completion task
    update_metadata_task = PythonOperator(
        task_id="update_metadata_success",
        python_callable=execute_update_metadata_success,
    )

    # --- Task Dependency Topology ---
    # 1. Decision branch routes to backfill or incremental ingestion
    decide_first_run_task >> [yfinance_backfill_task, alpha_vantage_incremental_task]

    # 2. Convergence into Great Expectations data quality gate
    [yfinance_backfill_task, alpha_vantage_incremental_task] >> ge_validate_task

    # 3. Clean Bronze data processed into Silver Parquet format
    ge_validate_task >> bronze_to_silver_task

    # 4. Silver Parquet data compiled into Gold dbt models in DuckDB
    bronze_to_silver_task >> dbt_run_task

    # 5. Validate Gold models with dbt schema & business rule tests
    dbt_run_task >> dbt_test_task

    # 6. Publish compiled Gold marts to hosted PostgreSQL database
    dbt_test_task >> publish_postgres_task

    # 7. Generate AI technical explanations for stock snapshot cards via OpenRouter
    publish_postgres_task >> generate_ai_task

    # 8. Mark pipeline execution successful & update high watermark
    generate_ai_task >> update_metadata_task
