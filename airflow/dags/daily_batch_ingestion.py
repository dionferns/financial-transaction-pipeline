"""Airflow DAG: daily_batch_ingestion

Picks up merchant settlement files deposited in the landing zone, validates
their schema, and loads clean rows into the Snowflake RAW layer. Designed to
be idempotent — re-running for the same execution date will re-process any
files still present in the landing zone partition for that date.

Schedule: 06:00 UTC daily (settlement files typically arrive by 05:30 UTC).
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models import Variable

# Callbacks are loaded from the plugins directory which is on sys.path inside
# the Airflow container (see docker-compose volumes).
from callbacks import on_failure_callback, on_sla_miss_callback

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure_callback,
}


@dag(
    dag_id="daily_batch_ingestion",
    description="Ingest daily merchant settlement files into Snowflake RAW layer.",
    schedule="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "batch", "snowflake"],
    sla_miss_callback=on_sla_miss_callback,
)
def daily_batch_ingestion() -> None:
    """DAG factory function — defines the task graph for daily batch ingestion."""

    @task(task_id="discover_landing_files", sla=timedelta(hours=1))
    def discover_landing_files(execution_date: str | None = None) -> list[str]:
        """Scan the landing zone partition for today's files.

        Args:
            execution_date: Logical date of the DAG run (``YYYY-MM-DD``).

        Returns:
            List of file paths discovered in the landing zone partition.
        """
        import sys
        sys.path.insert(0, "/opt/airflow/src")

        from src.ingestion.utils import discover_files

        landing_zone = os.getenv("LANDING_ZONE_PATH", "/opt/airflow/data/landing")
        scan_dir = f"{landing_zone}/{execution_date}" if execution_date else landing_zone

        discovered = [str(p) for p in discover_files(scan_dir)]

        if not discovered:
            import logging
            logging.getLogger(__name__).warning(
                "No files found in landing zone partition",
                extra={"scan_dir": scan_dir, "execution_date": execution_date},
            )
        return discovered

    @task(task_id="validate_and_load", sla=timedelta(hours=2))
    def validate_and_load(file_paths: list[str], execution_date: str | None = None) -> dict[str, int]:
        """Validate schema and load each file into Snowflake RAW.

        Args:
            file_paths: Paths returned by ``discover_landing_files``.
            execution_date: Logical date of the DAG run.

        Returns:
            Summary dict with ``files_processed``, ``rows_loaded``, ``rows_rejected``.
        """
        import sys
        sys.path.insert(0, "/opt/airflow/src")

        from src.ingestion.batch_loader import BatchLoader

        loader = BatchLoader()
        summary = loader.run(execution_date=execution_date)
        return summary

    @task(task_id="report_summary")
    def report_summary(summary: dict[str, int]) -> None:
        """Log the ingestion run summary for observability.

        Args:
            summary: Dict returned by ``validate_and_load``.
        """
        import logging
        logger = logging.getLogger(__name__)
        logger.info(
            "Batch ingestion complete",
            extra={
                "files_processed": summary.get("files_processed", 0),
                "rows_loaded": summary.get("rows_loaded", 0),
                "rows_rejected": summary.get("rows_rejected", 0),
            },
        )

    # Task graph
    file_paths = discover_landing_files()
    summary = validate_and_load(file_paths)
    report_summary(summary)


daily_batch_ingestion()
