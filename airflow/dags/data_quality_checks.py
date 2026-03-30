"""Airflow DAG: data_quality_checks

Executes the full SQL-based data quality check suite after transformations
complete. Critical failures cause the task to raise an exception (triggering
retries and then the failure callback), which halts the downstream notification
workflow. Warning-level failures are logged but do not block the pipeline.

Schedule: 10:00 UTC daily (after the transformation_pipeline DAG window).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.sensors.external_task import ExternalTaskSensor

from callbacks import on_failure_callback, on_sla_miss_callback

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure_callback,
}


@dag(
    dag_id="data_quality_checks",
    description="Run SQL data quality checks across all pipeline layers.",
    schedule="0 10 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["quality", "monitoring", "snowflake"],
    sla_miss_callback=on_sla_miss_callback,
)
def data_quality_checks() -> None:
    """DAG factory — defines the data quality check task graph."""

    # ------------------------------------------------------------------
    # Sensor: wait for transformation DAG to complete
    # ------------------------------------------------------------------
    wait_for_transformations = ExternalTaskSensor(
        task_id="wait_for_transformations",
        external_dag_id="transformation_pipeline",
        external_task_id=None,
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        execution_delta=timedelta(hours=2),
        timeout=7200,
        poke_interval=60,
        mode="reschedule",
    )

    @task(task_id="run_quality_checks", sla=timedelta(hours=1))
    def run_quality_checks(execution_date: str | None = None) -> dict[str, int]:
        """Execute the full data quality check suite for the given date.

        Args:
            execution_date: Logical date of the DAG run (``YYYY-MM-DD``).
                Passed automatically by Airflow via the TaskFlow ``ds`` macro.

        Returns:
            Summary dict with ``passed`` and ``failed`` check counts.

        Raises:
            :class:`~src.quality.runner.DataQualityFailure`: If any critical
                checks fail, causing the task to fail and triggering retries.
        """
        import sys
        sys.path.insert(0, "/opt/airflow/src")

        from src.connectors.snowflake_connector import SnowflakeConnector
        from src.quality.runner import DataQualityRunner

        connector = SnowflakeConnector.from_env()
        runner = DataQualityRunner(
            connector=connector,
            execution_date=execution_date or datetime.utcnow().strftime("%Y-%m-%d"),
        )
        results = runner.run()

        passed = sum(1 for r in results if r.passed)
        failed = sum(1 for r in results if not r.passed)
        return {"passed": passed, "failed": failed, "total": len(results)}

    @task(task_id="publish_quality_report")
    def publish_quality_report(summary: dict[str, int]) -> None:
        """Log the quality check summary for downstream dashboards.

        Args:
            summary: Dict returned by ``run_quality_checks``.
        """
        import logging
        logger = logging.getLogger(__name__)
        logger.info(
            "Data quality run summary",
            extra={
                "passed": summary.get("passed", 0),
                "failed": summary.get("failed", 0),
                "total": summary.get("total", 0),
                "pass_rate": (
                    round(summary["passed"] / summary["total"] * 100, 1)
                    if summary.get("total")
                    else 0
                ),
            },
        )

    # Task graph
    summary = run_quality_checks()
    wait_for_transformations >> summary
    publish_quality_report(summary)


data_quality_checks()
