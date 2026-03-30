"""Data quality check runner.

Executes the full check suite against Snowflake, logs each result as structured
JSON, persists results to the ``data_quality_results`` table, and raises an
exception if any critical checks fail — causing the Airflow task to retry or
alert.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime
from typing import Optional

import pandas as pd

from src.connectors.snowflake_connector import SnowflakeConnector
from src.quality.checks import DataQualityCheck, Severity, build_check_suite
from src.utils.logging_config import generate_correlation_id, get_logger

logger = get_logger(__name__)

RESULTS_TABLE = "data_quality_results"
RESULTS_SCHEMA = "ANALYTICS"


class DataQualityFailure(Exception):
    """Raised when one or more critical data quality checks fail."""


@dataclass
class CheckResult:
    """The outcome of a single data quality check execution.

    Attributes:
        check_name: Identifier of the check that was run.
        table: Table that was checked.
        measured_value: Scalar value returned by the check SQL.
        passed: Whether the check passed its threshold(s).
        severity: Severity of the check.
        description: Human-readable description.
        executed_at: UTC timestamp of execution.
        execution_date: Business date the check applies to.
        error_message: Set if the SQL itself raised an exception.
    """

    check_name: str
    table: str
    measured_value: Optional[float]
    passed: bool
    severity: Severity
    description: str
    executed_at: datetime
    execution_date: str
    error_message: Optional[str] = None


class DataQualityRunner:
    """Runs a suite of data quality checks and persists results to Snowflake.

    Args:
        connector: Snowflake connector to use for query execution and writes.
        execution_date: ISO date string (``YYYY-MM-DD``) scoping freshness checks.
        dry_run: If ``True``, results are logged but not written to Snowflake.
    """

    def __init__(
        self,
        connector: SnowflakeConnector,
        execution_date: str,
        dry_run: bool = False,
    ) -> None:
        self._connector = connector
        self._execution_date = execution_date
        self._dry_run = dry_run
        self._correlation_id = generate_correlation_id()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def run(self, checks: Optional[list[DataQualityCheck]] = None) -> list[CheckResult]:
        """Execute all checks and return their results.

        Args:
            checks: Explicit list of checks to run. Defaults to the full suite
                returned by :func:`~src.quality.checks.build_check_suite`.

        Returns:
            List of :class:`CheckResult` instances in execution order.

        Raises:
            :class:`DataQualityFailure`: If any critical check fails.
        """
        suite = checks or build_check_suite(self._execution_date)
        results: list[CheckResult] = []

        logger.info(
            "Starting data quality run",
            extra={
                "execution_date": self._execution_date,
                "check_count": len(suite),
                "dry_run": self._dry_run,
                "correlation_id": self._correlation_id,
            },
        )

        for check in suite:
            result = self._execute_check(check)
            results.append(result)

        self._persist_results(results)
        self._evaluate_failures(results)

        passed = sum(1 for r in results if r.passed)
        failed = sum(1 for r in results if not r.passed)
        logger.info(
            "Data quality run complete",
            extra={
                "passed": passed,
                "failed": failed,
                "total": len(results),
                "correlation_id": self._correlation_id,
            },
        )
        return results

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _execute_check(self, check: DataQualityCheck) -> CheckResult:
        """Run a single check and return its result."""
        executed_at = datetime.utcnow()
        try:
            rows = self._connector.execute(check.sql)
            measured_value = float(list(rows[0].values())[0]) if rows else None
            passed = check.evaluate(measured_value) if measured_value is not None else False
            error_message = None
        except Exception as exc:
            measured_value = None
            passed = False
            error_message = str(exc)
            logger.error(
                "Check SQL execution failed",
                extra={
                    "check_name": check.check_name,
                    "error": error_message,
                    "correlation_id": self._correlation_id,
                },
            )

        result = CheckResult(
            check_name=check.check_name,
            table=check.table,
            measured_value=measured_value,
            passed=passed,
            severity=check.severity,
            description=check.description,
            executed_at=executed_at,
            execution_date=self._execution_date,
            error_message=error_message,
        )

        log_fn = logger.info if passed else (logger.error if check.severity == Severity.CRITICAL else logger.warning)
        log_fn(
            "Data quality check result",
            extra={
                "check_name": check.check_name,
                "table": check.table,
                "passed": passed,
                "measured_value": measured_value,
                "severity": check.severity.value,
                "correlation_id": self._correlation_id,
            },
        )
        return result

    def _persist_results(self, results: list[CheckResult]) -> None:
        """Write check results to the ``data_quality_results`` table."""
        if self._dry_run:
            logger.info("Dry run — skipping result persistence")
            return

        records = [
            {
                "check_name": r.check_name,
                "table_name": r.table,
                "measured_value": r.measured_value,
                "passed": r.passed,
                "severity": r.severity.value,
                "description": r.description,
                "executed_at": r.executed_at.isoformat(),
                "execution_date": r.execution_date,
                "error_message": r.error_message,
                "correlation_id": self._correlation_id,
            }
            for r in results
        ]

        df = pd.DataFrame(records)
        try:
            self._connector.write_dataframe(
                df,
                table=RESULTS_TABLE,
                schema=RESULTS_SCHEMA,
                if_exists="append",
            )
        except Exception as exc:
            # Never let persistence failure mask a real quality failure.
            logger.error(
                "Failed to persist quality results",
                extra={"error": str(exc), "correlation_id": self._correlation_id},
            )

    def _evaluate_failures(self, results: list[CheckResult]) -> None:
        """Raise :class:`DataQualityFailure` if any critical checks failed."""
        critical_failures = [
            r for r in results if not r.passed and r.severity == Severity.CRITICAL
        ]
        if critical_failures:
            names = [r.check_name for r in critical_failures]
            raise DataQualityFailure(
                f"{len(critical_failures)} critical data quality check(s) failed: {names}"
            )
