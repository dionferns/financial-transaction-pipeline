"""Tests for the data quality check definitions and runner logic."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest

from src.quality.checks import DataQualityCheck, Severity, build_check_suite
from src.quality.runner import CheckResult, DataQualityFailure, DataQualityRunner


class TestDataQualityCheck:
    """Tests for the check evaluation logic."""

    def _make_check(self, **kwargs: object) -> DataQualityCheck:
        defaults = {
            "check_name": "test_check",
            "table": "TEST.table",
            "sql": "SELECT 1",
            "description": "Test check",
        }
        defaults.update(kwargs)
        return DataQualityCheck(**defaults)

    def test_exact_expected_value_passes(self) -> None:
        check = self._make_check(expected_value=0)
        assert check.evaluate(0.0) is True

    def test_wrong_expected_value_fails(self) -> None:
        check = self._make_check(expected_value=0)
        assert check.evaluate(5.0) is False

    def test_min_value_passes_when_above(self) -> None:
        check = self._make_check(min_value=100)
        assert check.evaluate(200.0) is True

    def test_min_value_fails_when_below(self) -> None:
        check = self._make_check(min_value=100)
        assert check.evaluate(50.0) is False

    def test_max_value_passes_when_below(self) -> None:
        check = self._make_check(max_value=1.0)
        assert check.evaluate(0.5) is True

    def test_max_value_fails_when_above(self) -> None:
        check = self._make_check(max_value=1.0)
        assert check.evaluate(1.5) is False

    def test_both_bounds_pass_within_range(self) -> None:
        check = self._make_check(min_value=0, max_value=100)
        assert check.evaluate(50.0) is True

    def test_both_bounds_fail_outside_range(self) -> None:
        check = self._make_check(min_value=0, max_value=100)
        assert check.evaluate(150.0) is False

    def test_no_thresholds_always_passes(self) -> None:
        check = self._make_check()
        assert check.evaluate(999.0) is True


class TestBuildCheckSuite:
    """Tests for the check suite builder."""

    def test_suite_is_non_empty(self) -> None:
        suite = build_check_suite("2025-01-03")
        assert len(suite) > 0

    def test_all_checks_have_names(self) -> None:
        for check in build_check_suite("2025-01-03"):
            assert check.check_name

    def test_all_checks_have_sql(self) -> None:
        for check in build_check_suite("2025-01-03"):
            assert check.sql.strip()

    def test_checks_include_critical_and_warning(self) -> None:
        suite = build_check_suite("2025-01-03")
        severities = {c.severity for c in suite}
        assert Severity.CRITICAL in severities
        assert Severity.WARNING in severities

    def test_execution_date_is_interpolated(self) -> None:
        suite = build_check_suite("2025-01-15")
        date_checks = [c for c in suite if "2025-01-15" in c.sql]
        assert len(date_checks) > 0


class TestDataQualityRunner:
    """Tests for the runner's orchestration and failure logic."""

    def _make_runner(self, connector: MagicMock, execution_date: str = "2025-01-03") -> DataQualityRunner:
        return DataQualityRunner(
            connector=connector,
            execution_date=execution_date,
            dry_run=True,
        )

    def _make_passing_check(self) -> DataQualityCheck:
        return DataQualityCheck(
            check_name="passing_check",
            table="TEST.table",
            sql="SELECT 0",
            description="Should pass",
            severity=Severity.CRITICAL,
            expected_value=0,
        )

    def _make_failing_check(self) -> DataQualityCheck:
        return DataQualityCheck(
            check_name="failing_check",
            table="TEST.table",
            sql="SELECT 5",
            description="Should fail",
            severity=Severity.CRITICAL,
            expected_value=0,
        )

    def test_passing_check_returns_passed_result(self) -> None:
        connector = MagicMock()
        connector.execute.return_value = [{"count": 0}]
        runner = self._make_runner(connector)
        results = runner.run(checks=[self._make_passing_check()])
        assert results[0].passed is True

    def test_failing_critical_check_raises(self) -> None:
        connector = MagicMock()
        connector.execute.return_value = [{"count": 5}]
        runner = self._make_runner(connector)
        with pytest.raises(DataQualityFailure, match="critical"):
            runner.run(checks=[self._make_failing_check()])

    def test_failing_warning_check_does_not_raise(self) -> None:
        connector = MagicMock()
        connector.execute.return_value = [{"count": 5}]
        runner = self._make_runner(connector)
        warning_check = DataQualityCheck(
            check_name="warning_check",
            table="TEST.table",
            sql="SELECT 5",
            description="Warning only",
            severity=Severity.WARNING,
            expected_value=0,
        )
        results = runner.run(checks=[warning_check])
        assert results[0].passed is False

    def test_sql_exception_marks_check_as_failed(self) -> None:
        connector = MagicMock()
        connector.execute.side_effect = RuntimeError("Connection refused")
        runner = self._make_runner(connector)
        results = runner.run(checks=[self._make_passing_check()])
        assert results[0].passed is False
        assert results[0].error_message is not None

    def test_multiple_checks_all_reported(self) -> None:
        connector = MagicMock()
        connector.execute.return_value = [{"count": 0}]
        runner = self._make_runner(connector)
        checks = [self._make_passing_check(), self._make_passing_check()]
        checks[1] = DataQualityCheck(
            check_name="second_passing_check",
            table="TEST.table",
            sql="SELECT 0",
            description="Also passes",
            severity=Severity.WARNING,
            expected_value=0,
        )
        results = runner.run(checks=checks)
        assert len(results) == 2
        assert all(r.passed for r in results)
