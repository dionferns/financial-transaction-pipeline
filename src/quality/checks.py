"""SQL-based data quality check definitions.

Each check is a dataclass that carries the SQL to execute and the threshold
parameters required to determine a pass or fail. Checks are self-describing
so that the runner can log meaningful results without additional context.

Severity levels:
  - ``critical`` — pipeline halts and an alert is raised.
  - ``warning``  — pipeline continues but a warning is logged and persisted.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class Severity(str, Enum):
    """Check severity that determines downstream handling of failures."""

    CRITICAL = "critical"
    WARNING = "warning"


@dataclass
class DataQualityCheck:
    """A single data quality check definition.

    Attributes:
        check_name: Unique identifier for this check.
        table: Fully-qualified table name (``schema.table``).
        sql: SQL query whose first column of the first row is the measured value.
        description: Human-readable description of what is being validated.
        severity: How pipeline execution should respond to a failure.
        min_value: Inclusive lower bound for a passing measurement.
        max_value: Inclusive upper bound for a passing measurement.
        expected_value: Exact expected value (used for equality checks).
        tags: Arbitrary labels for grouping checks (e.g. ``['freshness', 'raw']``).
    """

    check_name: str
    table: str
    sql: str
    description: str
    severity: Severity = Severity.CRITICAL
    min_value: Optional[float] = None
    max_value: Optional[float] = None
    expected_value: Optional[float] = None
    tags: list[str] = field(default_factory=list)

    def evaluate(self, measured_value: float) -> bool:
        """Determine whether *measured_value* satisfies this check's thresholds.

        Args:
            measured_value: The scalar value returned by executing :attr:`sql`.

        Returns:
            ``True`` if the check passes, ``False`` otherwise.
        """
        if self.expected_value is not None:
            return measured_value == self.expected_value
        if self.min_value is not None and measured_value < self.min_value:
            return False
        if self.max_value is not None and measured_value > self.max_value:
            return False
        return True


# ---------------------------------------------------------------------------
# Check catalogue
# ---------------------------------------------------------------------------

def build_check_suite(execution_date: str) -> list[DataQualityCheck]:
    """Return the full catalogue of data quality checks for *execution_date*.

    Args:
        execution_date: ISO date string (``YYYY-MM-DD``) used to scope freshness
            and row-count checks to a single processing day.

    Returns:
        Ordered list of :class:`DataQualityCheck` instances.
    """
    return [
        # ------------------------------------------------------------------
        # Raw layer checks
        # ------------------------------------------------------------------
        DataQualityCheck(
            check_name="raw_transactions_row_count",
            table="RAW.raw_transactions",
            sql=f"""
                SELECT COUNT(*) AS row_count
                FROM RAW.raw_transactions
                WHERE DATE(timestamp) = '{execution_date}'
            """,
            description=f"Minimum expected raw transaction rows for {execution_date}.",
            severity=Severity.CRITICAL,
            min_value=1,
            tags=["raw", "volume"],
        ),
        DataQualityCheck(
            check_name="raw_transactions_no_null_transaction_id",
            table="RAW.raw_transactions",
            sql="""
                SELECT COUNT(*) AS null_count
                FROM RAW.raw_transactions
                WHERE transaction_id IS NULL
            """,
            description="Raw transactions must never have a null transaction_id.",
            severity=Severity.CRITICAL,
            expected_value=0,
            tags=["raw", "completeness"],
        ),
        DataQualityCheck(
            check_name="raw_transactions_no_negative_amounts",
            table="RAW.raw_transactions",
            sql="""
                SELECT COUNT(*) AS negative_count
                FROM RAW.raw_transactions
                WHERE CAST(amount AS FLOAT) <= 0
            """,
            description="All transaction amounts in the raw layer must be positive.",
            severity=Severity.CRITICAL,
            expected_value=0,
            tags=["raw", "validity"],
        ),
        DataQualityCheck(
            check_name="raw_transactions_amount_upper_bound",
            table="RAW.raw_transactions",
            sql="""
                SELECT COUNT(*) AS suspicious_count
                FROM RAW.raw_transactions
                WHERE CAST(amount AS FLOAT) > 1000000
                  AND is_flagged IS DISTINCT FROM TRUE
            """,
            description="Unflagged transactions above £1,000,000 indicate a data issue.",
            severity=Severity.WARNING,
            expected_value=0,
            tags=["raw", "validity", "fraud"],
        ),
        # ------------------------------------------------------------------
        # Staging layer checks
        # ------------------------------------------------------------------
        DataQualityCheck(
            check_name="stg_transactions_unique_ids",
            table="STAGING.stg_transactions",
            sql="""
                SELECT COUNT(*) - COUNT(DISTINCT transaction_id) AS duplicate_count
                FROM STAGING.stg_transactions
            """,
            description="Staged transaction IDs must be unique.",
            severity=Severity.CRITICAL,
            expected_value=0,
            tags=["staging", "uniqueness"],
        ),
        DataQualityCheck(
            check_name="stg_transactions_null_customer_id",
            table="STAGING.stg_transactions",
            sql="""
                SELECT ROUND(
                    100.0 * SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) / COUNT(*),
                    2
                ) AS null_pct
                FROM STAGING.stg_transactions
            """,
            description="Null customer_id percentage must remain below 1%.",
            severity=Severity.CRITICAL,
            max_value=1.0,
            tags=["staging", "completeness"],
        ),
        DataQualityCheck(
            check_name="stg_transactions_currency_accepted_values",
            table="STAGING.stg_transactions",
            sql="""
                SELECT COUNT(*) AS invalid_count
                FROM STAGING.stg_transactions
                WHERE currency NOT IN ('GBP', 'USD', 'EUR', 'AUD', 'CAD', 'JPY', 'CHF')
            """,
            description="All currencies must be in the approved ISO 4217 set.",
            severity=Severity.CRITICAL,
            expected_value=0,
            tags=["staging", "validity"],
        ),
        DataQualityCheck(
            check_name="stg_transactions_referential_integrity_merchants",
            table="STAGING.stg_transactions",
            sql="""
                SELECT COUNT(*) AS orphan_count
                FROM STAGING.stg_transactions t
                LEFT JOIN STAGING.stg_merchants m ON t.merchant_id = m.merchant_id
                WHERE t.merchant_id IS NOT NULL
                  AND m.merchant_id IS NULL
            """,
            description="All non-null merchant_ids in transactions must exist in merchants.",
            severity=Severity.WARNING,
            expected_value=0,
            tags=["staging", "referential_integrity"],
        ),
        # ------------------------------------------------------------------
        # Analytics layer checks
        # ------------------------------------------------------------------
        DataQualityCheck(
            check_name="fct_transactions_no_future_timestamps",
            table="ANALYTICS.fct_transactions",
            sql="""
                SELECT COUNT(*) AS future_count
                FROM ANALYTICS.fct_transactions
                WHERE transaction_date > CURRENT_DATE()
            """,
            description="Fact table must contain no transactions dated in the future.",
            severity=Severity.CRITICAL,
            expected_value=0,
            tags=["analytics", "validity"],
        ),
        DataQualityCheck(
            check_name="agg_daily_merchant_volume_freshness",
            table="ANALYTICS.agg_daily_merchant_volume",
            sql=f"""
                SELECT COUNT(*) AS row_count
                FROM ANALYTICS.agg_daily_merchant_volume
                WHERE transaction_date = '{execution_date}'
            """,
            description=f"Daily merchant volume aggregate must be populated for {execution_date}.",
            severity=Severity.CRITICAL,
            min_value=1,
            tags=["analytics", "freshness"],
        ),
    ]
