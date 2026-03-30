"""Airflow DAG: transformation_pipeline

Runs dbt transformations across the staging, intermediate, and mart layers
after the daily batch ingestion DAG has completed. Uses the BashOperator to
invoke dbt CLI commands so that dbt's native logging and artefact generation
are preserved.

Schedule: 08:00 UTC daily (gives the ingestion DAG a 2-hour window to complete).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

from callbacks import on_failure_callback, on_sla_miss_callback

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
    "on_failure_callback": on_failure_callback,
}

DBT_DIR = "/opt/airflow/dbt"
DBT_TARGET = "prod"


@dag(
    dag_id="transformation_pipeline",
    description="Run dbt transformations: staging → intermediate → mart layer.",
    schedule="0 8 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["dbt", "transformation", "snowflake"],
    sla_miss_callback=on_sla_miss_callback,
)
def transformation_pipeline() -> None:
    """DAG factory — defines the dbt transformation task graph."""

    # ------------------------------------------------------------------
    # Sensor: wait for upstream ingestion to complete
    # ------------------------------------------------------------------
    wait_for_ingestion = ExternalTaskSensor(
        task_id="wait_for_ingestion",
        external_dag_id="daily_batch_ingestion",
        external_task_id=None,  # waits for the whole DAG
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        execution_delta=timedelta(hours=2),
        timeout=7200,
        poke_interval=60,
        mode="reschedule",
    )

    # ------------------------------------------------------------------
    # dbt: install packages (idempotent)
    # ------------------------------------------------------------------
    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"cd {DBT_DIR} && dbt deps --target {DBT_TARGET}",
        sla=timedelta(minutes=5),
    )

    # ------------------------------------------------------------------
    # dbt: run staging models
    # ------------------------------------------------------------------
    dbt_run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=(
            f"cd {DBT_DIR} && dbt run "
            f"--select staging "
            f"--target {DBT_TARGET} "
            f"--vars '{{\"execution_date\": \"{{{{ ds }}}}\"}}'  "
        ),
        sla=timedelta(minutes=30),
    )

    # ------------------------------------------------------------------
    # dbt: test staging models
    # ------------------------------------------------------------------
    dbt_test_staging = BashOperator(
        task_id="dbt_test_staging",
        bash_command=f"cd {DBT_DIR} && dbt test --select staging --target {DBT_TARGET}",
        sla=timedelta(minutes=15),
    )

    # ------------------------------------------------------------------
    # dbt: run mart models (includes intermediate as ephemeral deps)
    # ------------------------------------------------------------------
    dbt_run_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=(
            f"cd {DBT_DIR} && dbt run "
            f"--select marts "
            f"--target {DBT_TARGET} "
            f"--vars '{{\"execution_date\": \"{{{{ ds }}}}\"}}'  "
        ),
        sla=timedelta(hours=1),
    )

    # ------------------------------------------------------------------
    # dbt: test mart models
    # ------------------------------------------------------------------
    dbt_test_marts = BashOperator(
        task_id="dbt_test_marts",
        bash_command=f"cd {DBT_DIR} && dbt test --select marts --target {DBT_TARGET}",
        sla=timedelta(minutes=15),
    )

    # ------------------------------------------------------------------
    # dbt: generate documentation
    # ------------------------------------------------------------------
    dbt_docs_generate = BashOperator(
        task_id="dbt_docs_generate",
        bash_command=f"cd {DBT_DIR} && dbt docs generate --target {DBT_TARGET}",
        sla=timedelta(minutes=10),
    )

    # Task graph
    (
        wait_for_ingestion
        >> dbt_deps
        >> dbt_run_staging
        >> dbt_test_staging
        >> dbt_run_marts
        >> dbt_test_marts
        >> dbt_docs_generate
    )


transformation_pipeline()
