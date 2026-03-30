"""Tests for the batch ingestion utilities and BatchLoader."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from src.ingestion.utils import (
    SchemaValidationError,
    discover_files,
    infer_file_type,
    validate_batch_schema,
)


class TestDiscoverFiles:
    """Tests for the landing zone file discovery helper."""

    def test_discovers_csv_files(self, temp_landing_zone: Path) -> None:
        (temp_landing_zone / "transactions_2025_01.csv").write_text("col1,col2\nval1,val2")
        files = list(discover_files(temp_landing_zone))
        assert len(files) == 1
        assert files[0].suffix == ".csv"

    def test_ignores_non_csv_parquet_files(self, temp_landing_zone: Path) -> None:
        (temp_landing_zone / "readme.txt").write_text("ignore me")
        (temp_landing_zone / "data.json").write_text("{}")
        files = list(discover_files(temp_landing_zone))
        assert len(files) == 0

    def test_discovers_parquet_files(self, temp_landing_zone: Path) -> None:
        df = pd.DataFrame({"a": [1, 2]})
        df.to_parquet(temp_landing_zone / "data.parquet")
        files = list(discover_files(temp_landing_zone))
        assert any(f.suffix == ".parquet" for f in files)

    def test_nonexistent_directory_yields_nothing(self) -> None:
        files = list(discover_files("/nonexistent/path/that/does/not/exist"))
        assert files == []

    def test_returns_files_in_sorted_order(self, temp_landing_zone: Path) -> None:
        (temp_landing_zone / "b_file.csv").write_text("x")
        (temp_landing_zone / "a_file.csv").write_text("x")
        files = list(discover_files(temp_landing_zone))
        names = [f.name for f in files]
        assert names == sorted(names)


class TestValidateBatchSchema:
    """Tests for the batch file schema validator."""

    def test_valid_transactions_schema_passes(self, sample_transactions_df: pd.DataFrame) -> None:
        missing = validate_batch_schema(sample_transactions_df, "transactions")
        assert missing == []

    def test_missing_column_is_reported(self, sample_transactions_df: pd.DataFrame) -> None:
        df = sample_transactions_df.drop(columns=["customer_id"])
        missing = validate_batch_schema(df, "transactions")
        assert "customer_id" in missing

    def test_multiple_missing_columns_are_reported(self, sample_transactions_df: pd.DataFrame) -> None:
        df = sample_transactions_df.drop(columns=["customer_id", "amount"])
        missing = validate_batch_schema(df, "transactions")
        assert "customer_id" in missing
        assert "amount" in missing

    def test_unknown_file_type_raises(self, sample_transactions_df: pd.DataFrame) -> None:
        with pytest.raises(SchemaValidationError, match="Unknown file type"):
            validate_batch_schema(sample_transactions_df, "unknown_type")

    def test_valid_merchants_schema_passes(self, sample_merchants_df: pd.DataFrame) -> None:
        missing = validate_batch_schema(sample_merchants_df, "merchants")
        assert missing == []

    def test_valid_customers_schema_passes(self, sample_customers_df: pd.DataFrame) -> None:
        missing = validate_batch_schema(sample_customers_df, "customers")
        assert missing == []

    def test_column_check_is_case_insensitive(self, sample_transactions_df: pd.DataFrame) -> None:
        df = sample_transactions_df.rename(columns={"customer_id": "CUSTOMER_ID"})
        missing = validate_batch_schema(df, "transactions")
        assert "customer_id" not in missing


class TestInferFileType:
    """Tests for the filename-based file type inference."""

    @pytest.mark.parametrize(
        "filename,expected",
        [
            ("transactions_2025_01.csv", "transactions"),
            ("merchants_jan.csv", "merchants"),
            ("customers_batch.parquet", "customers"),
            ("TRANSACTIONS_DAILY.CSV", "transactions"),
            ("random_report.csv", "unknown"),
            ("settlements.csv", "unknown"),
        ],
    )
    def test_infers_correct_type(self, filename: str, expected: str) -> None:
        assert infer_file_type(filename) == expected
