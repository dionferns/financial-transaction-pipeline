"""Batch ingestion loader for merchant settlement files.

Reads CSV/Parquet files from the landing zone, validates their schema, rejects
malformed rows, and writes clean data to the Snowflake staging layer. Designed
to be called directly by the Airflow ``daily_batch_ingestion`` DAG.
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path
from typing import Optional

import pandas as pd

from src.ingestion.utils import (
    SchemaValidationError,
    discover_files,
    infer_file_type,
    read_file,
    validate_batch_schema,
)
from src.utils.logging_config import generate_correlation_id, get_logger

logger = get_logger(__name__)


class BatchLoader:
    """Orchestrates the discovery, validation, and loading of batch settlement files.

    Args:
        landing_zone: Path to the directory where raw files are deposited.
        processed_zone: Path where successfully loaded files are archived.
        snowflake_schema: Snowflake schema that staging tables reside in.
    """

    def __init__(
        self,
        landing_zone: Optional[str] = None,
        processed_zone: Optional[str] = None,
        snowflake_schema: str = "STAGING",
    ) -> None:
        self.landing_zone = Path(landing_zone or os.getenv("LANDING_ZONE_PATH", "./data/landing"))
        self.processed_zone = Path(processed_zone or os.getenv("PROCESSED_ZONE_PATH", "./data/processed"))
        self.snowflake_schema = snowflake_schema
        self._correlation_id = generate_correlation_id()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def run(self, execution_date: Optional[str] = None) -> dict[str, int]:
        """Discover and load all unprocessed files in the landing zone.

        Args:
            execution_date: Optional date string (``YYYY-MM-DD``) used to scope
                the scan to a specific partition sub-directory. If omitted, the
                top-level landing zone is scanned.

        Returns:
            Summary dict with ``files_processed``, ``rows_loaded``, and
            ``rows_rejected`` counts.
        """
        scan_dir = self.landing_zone
        if execution_date:
            scan_dir = self.landing_zone / execution_date

        logger.info(
            "Starting batch load run",
            extra={"scan_dir": str(scan_dir), "correlation_id": self._correlation_id},
        )

        summary: dict[str, int] = {"files_processed": 0, "rows_loaded": 0, "rows_rejected": 0}

        for file_path in discover_files(scan_dir):
            file_type = infer_file_type(file_path.name)
            if file_type == "unknown":
                logger.warning(
                    "Skipping file with unrecognised type",
                    extra={"file": file_path.name, "correlation_id": self._correlation_id},
                )
                continue

            rows_loaded, rows_rejected = self._process_file(file_path, file_type)
            summary["files_processed"] += 1
            summary["rows_loaded"] += rows_loaded
            summary["rows_rejected"] += rows_rejected

        logger.info(
            "Batch load run complete",
            extra={**summary, "correlation_id": self._correlation_id},
        )
        return summary

    def validate_file(self, path: Path, file_type: str) -> tuple[pd.DataFrame, pd.DataFrame]:
        """Load a file and split it into valid and rejected DataFrames.

        Args:
            path: Path to the CSV or Parquet file.
            file_type: Logical type (``'transactions'``, ``'merchants'``, etc.).

        Returns:
            Tuple of ``(valid_df, rejected_df)``.

        Raises:
            :class:`~src.ingestion.utils.SchemaValidationError`: If required columns
                are missing entirely.
        """
        df = read_file(path)
        missing = validate_batch_schema(df, file_type)
        if missing:
            raise SchemaValidationError(
                f"File '{path.name}' is missing required columns: {missing}"
            )

        null_mask = df.isnull().any(axis=1)
        rejected = df[null_mask].copy()
        valid = df[~null_mask].copy()

        logger.info(
            "File validated",
            extra={
                "file": path.name,
                "valid_rows": len(valid),
                "rejected_rows": len(rejected),
                "correlation_id": self._correlation_id,
            },
        )
        return valid, rejected

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _process_file(self, file_path: Path, file_type: str) -> tuple[int, int]:
        """Validate and load a single file into Snowflake.

        Args:
            file_path: Path to the file.
            file_type: Logical file type string.

        Returns:
            Tuple of ``(rows_loaded, rows_rejected)``.
        """
        logger.info(
            "Processing file",
            extra={"file": file_path.name, "file_type": file_type, "correlation_id": self._correlation_id},
        )

        try:
            valid_df, rejected_df = self.validate_file(file_path, file_type)
        except (SchemaValidationError, ValueError) as exc:
            logger.error(
                "File validation failed — skipping",
                extra={"file": file_path.name, "error": str(exc), "correlation_id": self._correlation_id},
            )
            return 0, 0

        table_map = {
            "transactions": "raw_transactions",
            "merchants": "raw_merchants",
            "customers": "raw_customers",
        }
        target_table = table_map.get(file_type, f"raw_{file_type}")

        try:
            from src.connectors.snowflake_connector import SnowflakeConnector

            connector = SnowflakeConnector.from_env()
            valid_df["_loaded_at"] = datetime.utcnow().isoformat()
            valid_df["_source_file"] = file_path.name
            connector.write_dataframe(valid_df, table=target_table, schema=self.snowflake_schema, if_exists="append")
        except Exception as exc:
            logger.error(
                "Snowflake write failed",
                extra={"file": file_path.name, "error": str(exc), "correlation_id": self._correlation_id},
            )
            raise

        if not rejected_df.empty:
            self._archive_rejected(rejected_df, file_path.name)

        self._archive_processed(file_path)

        return len(valid_df), len(rejected_df)

    def _archive_processed(self, file_path: Path) -> None:
        """Move a successfully processed file to the processed zone."""
        dest_dir = self.processed_zone / datetime.utcnow().strftime("%Y-%m-%d")
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest = dest_dir / file_path.name
        file_path.rename(dest)
        logger.debug("Archived processed file", extra={"dest": str(dest)})

    def _archive_rejected(self, rejected_df: pd.DataFrame, source_filename: str) -> None:
        """Write rejected rows to a quarantine file for investigation."""
        quarantine_dir = self.processed_zone / "quarantine" / datetime.utcnow().strftime("%Y-%m-%d")
        quarantine_dir.mkdir(parents=True, exist_ok=True)
        stem = Path(source_filename).stem
        dest = quarantine_dir / f"{stem}_rejected.csv"
        rejected_df.to_csv(dest, index=False)
        logger.warning(
            "Rejected rows archived to quarantine",
            extra={"dest": str(dest), "rows": len(rejected_df)},
        )
