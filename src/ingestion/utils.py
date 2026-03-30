"""Shared utilities for the ingestion layer.

Covers file discovery in the landing zone, schema validation for batch files,
and lightweight helper functions used across ingestion components.
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path
from typing import Iterator

import pandas as pd

from src.utils.logging_config import get_logger

logger = get_logger(__name__)

# Expected columns for each batch file type.
TRANSACTION_COLUMNS: frozenset[str] = frozenset(
    {
        "transaction_id",
        "customer_id",
        "merchant_id",
        "transaction_type",
        "amount",
        "currency",
        "status",
        "timestamp",
        "description",
        "card_last_four",
    }
)

MERCHANT_COLUMNS: frozenset[str] = frozenset(
    {"merchant_id", "merchant_name", "category_code", "country_code", "onboarded_at"}
)

CUSTOMER_COLUMNS: frozenset[str] = frozenset(
    {"customer_id", "first_name", "last_name", "email", "country_code", "created_at"}
)

SCHEMA_MAP: dict[str, frozenset[str]] = {
    "transactions": TRANSACTION_COLUMNS,
    "merchants": MERCHANT_COLUMNS,
    "customers": CUSTOMER_COLUMNS,
}


class SchemaValidationError(Exception):
    """Raised when a batch file is missing required columns."""


def discover_files(directory: str | Path, extensions: tuple[str, ...] = (".csv", ".parquet")) -> Iterator[Path]:
    """Yield all files with the given extensions from *directory*.

    Args:
        directory: Root directory to scan (non-recursive).
        extensions: Tuple of file suffixes to include (lower-cased).

    Yields:
        :class:`~pathlib.Path` objects for each discovered file.
    """
    root = Path(directory)
    if not root.exists():
        logger.warning("Landing zone directory does not exist", extra={"path": str(root)})
        return

    for entry in sorted(root.iterdir()):
        if entry.is_file() and entry.suffix.lower() in extensions:
            logger.debug("Discovered file", extra={"file": entry.name})
            yield entry


def validate_batch_schema(df: pd.DataFrame, file_type: str) -> list[str]:
    """Check that *df* contains all required columns for *file_type*.

    Args:
        df: DataFrame loaded from the batch file.
        file_type: One of ``'transactions'``, ``'merchants'``, or ``'customers'``.

    Returns:
        List of missing column names (empty list means schema is valid).

    Raises:
        :class:`SchemaValidationError` if *file_type* is unrecognised.
    """
    if file_type not in SCHEMA_MAP:
        raise SchemaValidationError(f"Unknown file type '{file_type}'. Expected one of {list(SCHEMA_MAP)}")

    required = SCHEMA_MAP[file_type]
    actual = frozenset(df.columns.str.lower())
    missing = sorted(required - actual)
    return missing


def read_file(path: Path) -> pd.DataFrame:
    """Read a CSV or Parquet file into a DataFrame.

    Args:
        path: Path to the file to read.

    Returns:
        Loaded :class:`~pandas.DataFrame`.

    Raises:
        ValueError: If the file extension is unsupported.
    """
    suffix = path.suffix.lower()
    if suffix == ".csv":
        return pd.read_csv(path, dtype=str)
    elif suffix == ".parquet":
        return pd.read_parquet(path)
    else:
        raise ValueError(f"Unsupported file format: {suffix}")


def build_landing_path(base_dir: str | Path, filename: str) -> Path:
    """Construct a partitioned landing path for the given filename.

    Files are placed under ``<base_dir>/<YYYY-MM-DD>/<filename>`` using today's
    UTC date so that daily partitions are created automatically.

    Args:
        base_dir: Root landing zone directory.
        filename: Original filename (including extension).

    Returns:
        Full :class:`~pathlib.Path` for the target file.
    """
    date_partition = datetime.utcnow().strftime("%Y-%m-%d")
    target_dir = Path(base_dir) / date_partition
    target_dir.mkdir(parents=True, exist_ok=True)
    return target_dir / filename


def infer_file_type(filename: str) -> str:
    """Infer the logical file type from the filename stem.

    Matches against known keywords: ``transactions``, ``merchants``, ``customers``.

    Args:
        filename: Filename (with or without extension).

    Returns:
        One of ``'transactions'``, ``'merchants'``, ``'customers'``, or ``'unknown'``.
    """
    stem = Path(filename).stem.lower()
    for key in SCHEMA_MAP:
        if key in stem:
            return key
    return "unknown"
