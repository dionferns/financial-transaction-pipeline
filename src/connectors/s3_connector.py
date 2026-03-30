"""Storage connector abstracting S3 and a local filesystem fallback.

When ``USE_S3=true`` is set the connector talks to AWS S3 via boto3. Otherwise
it operates on the local filesystem, which is ideal for local development and
Docker Compose environments.
"""

from __future__ import annotations

import os
import shutil
from io import BytesIO
from pathlib import Path
from typing import Iterator, Optional

import pandas as pd

from src.utils.logging_config import get_logger

logger = get_logger(__name__)


class StorageConnector:
    """Unified interface for reading/writing files from S3 or local disk.

    Args:
        use_s3: Force S3 mode. Defaults to the ``USE_S3`` env var (``false``).
        bucket: S3 bucket name (required when *use_s3* is ``True``).
        prefix: Key prefix within the bucket (analogous to a base directory).
        region: AWS region (defaults to ``AWS_REGION`` env var or ``eu-west-1``).
    """

    def __init__(
        self,
        use_s3: Optional[bool] = None,
        bucket: Optional[str] = None,
        prefix: str = "",
        region: Optional[str] = None,
    ) -> None:
        self._use_s3 = use_s3 if use_s3 is not None else os.getenv("USE_S3", "false").lower() == "true"
        self._bucket = bucket or os.getenv("S3_BUCKET_NAME", "")
        self._prefix = prefix.rstrip("/")
        self._region = region or os.getenv("AWS_REGION", "eu-west-1")
        self._s3_client = None

        if self._use_s3:
            self._init_s3()

    # ------------------------------------------------------------------
    # Initialisation helpers
    # ------------------------------------------------------------------

    def _init_s3(self) -> None:
        """Lazily create the boto3 S3 client."""
        import boto3

        self._s3_client = boto3.client(
            "s3",
            region_name=self._region,
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        )
        logger.info("S3 client initialised", extra={"bucket": self._bucket, "region": self._region})

    # ------------------------------------------------------------------
    # Core operations
    # ------------------------------------------------------------------

    def list_files(self, path: str) -> Iterator[str]:
        """Yield file paths/keys under *path*.

        Args:
            path: Relative path (local) or S3 prefix suffix.

        Yields:
            String paths or S3 keys.
        """
        if self._use_s3:
            yield from self._list_s3(path)
        else:
            yield from self._list_local(path)

    def read_file(self, path: str) -> bytes:
        """Read a file and return its raw bytes.

        Args:
            path: Relative path (local) or S3 key suffix.

        Returns:
            File content as bytes.
        """
        if self._use_s3:
            return self._read_s3(path)
        return self._read_local(path)

    def write_file(self, path: str, content: bytes) -> None:
        """Write *content* bytes to *path*.

        Args:
            path: Relative path (local) or S3 key suffix.
            content: Bytes to write.
        """
        if self._use_s3:
            self._write_s3(path, content)
        else:
            self._write_local(path, content)

    def read_dataframe(self, path: str) -> pd.DataFrame:
        """Read a CSV or Parquet file into a DataFrame.

        Args:
            path: Relative file path or S3 key suffix.

        Returns:
            Loaded :class:`~pandas.DataFrame`.
        """
        content = self.read_file(path)
        buf = BytesIO(content)
        if path.endswith(".parquet"):
            return pd.read_parquet(buf)
        return pd.read_csv(buf, dtype=str)

    def write_dataframe(self, df: pd.DataFrame, path: str, format: str = "parquet") -> None:
        """Write a DataFrame to *path* in the specified format.

        Args:
            df: DataFrame to serialise.
            path: Destination file path or S3 key suffix.
            format: ``'parquet'`` or ``'csv'``.
        """
        buf = BytesIO()
        if format == "parquet":
            df.to_parquet(buf, index=False)
        else:
            df.to_csv(buf, index=False)
        self.write_file(path, buf.getvalue())

    def delete_file(self, path: str) -> None:
        """Delete a file from the storage backend.

        Args:
            path: Relative path (local) or S3 key suffix.
        """
        if self._use_s3:
            key = self._full_key(path)
            self._s3_client.delete_object(Bucket=self._bucket, Key=key)  # type: ignore[union-attr]
            logger.debug("Deleted S3 object", extra={"key": key})
        else:
            full = Path(path)
            if full.exists():
                full.unlink()
                logger.debug("Deleted local file", extra={"path": str(full)})

    # ------------------------------------------------------------------
    # S3 backend
    # ------------------------------------------------------------------

    def _full_key(self, path: str) -> str:
        return f"{self._prefix}/{path}".lstrip("/") if self._prefix else path

    def _list_s3(self, path: str) -> Iterator[str]:
        prefix = self._full_key(path)
        paginator = self._s3_client.get_paginator("list_objects_v2")  # type: ignore[union-attr]
        for page in paginator.paginate(Bucket=self._bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                yield obj["Key"]

    def _read_s3(self, path: str) -> bytes:
        key = self._full_key(path)
        response = self._s3_client.get_object(Bucket=self._bucket, Key=key)  # type: ignore[union-attr]
        return response["Body"].read()

    def _write_s3(self, path: str, content: bytes) -> None:
        key = self._full_key(path)
        self._s3_client.put_object(Bucket=self._bucket, Key=key, Body=content)  # type: ignore[union-attr]
        logger.debug("Wrote S3 object", extra={"bucket": self._bucket, "key": key})

    # ------------------------------------------------------------------
    # Local filesystem backend
    # ------------------------------------------------------------------

    def _list_local(self, path: str) -> Iterator[str]:
        root = Path(path)
        if not root.exists():
            return
        for entry in sorted(root.iterdir()):
            if entry.is_file():
                yield str(entry)

    def _read_local(self, path: str) -> bytes:
        return Path(path).read_bytes()

    def _write_local(self, path: str, content: bytes) -> None:
        dest = Path(path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(content)
        logger.debug("Wrote local file", extra={"path": str(dest)})
