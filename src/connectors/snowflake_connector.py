"""Snowflake connector with connection pooling, retry logic, and a DataFrame writer.

All Snowflake configuration is read from environment variables so that no
credentials are ever embedded in code. Use :meth:`SnowflakeConnector.from_env`
as the standard factory.
"""

from __future__ import annotations

import os
from contextlib import contextmanager
from typing import Any, Generator, Optional

import pandas as pd
import sqlalchemy
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from tenacity import retry, stop_after_attempt, wait_exponential

from src.utils.logging_config import get_logger

logger = get_logger(__name__)


class SnowflakeConnectionError(Exception):
    """Raised when a Snowflake connection cannot be established."""


class SnowflakeConnector:
    """Manages a SQLAlchemy connection pool to Snowflake.

    Args:
        account: Snowflake account identifier (e.g. ``xy12345.eu-west-1``).
        user: Snowflake username.
        password: Snowflake password.
        database: Target database name.
        warehouse: Virtual warehouse to use for queries.
        role: Snowflake role to assume.
        schema: Default schema (overridable per call).
        pool_size: Number of persistent connections to maintain.
        max_overflow: Extra connections allowed beyond *pool_size*.
    """

    def __init__(
        self,
        account: str,
        user: str,
        password: str,
        database: str,
        warehouse: str,
        role: str,
        schema: str = "PUBLIC",
        pool_size: int = 5,
        max_overflow: int = 10,
    ) -> None:
        self._account = account
        self._user = user
        self._database = database
        self._warehouse = warehouse
        self._role = role
        self._schema = schema
        self._engine: Optional[Engine] = None
        self._pool_size = pool_size
        self._max_overflow = max_overflow
        # Password is stored only in memory — never logged.
        self._password = password

    # ------------------------------------------------------------------
    # Factory
    # ------------------------------------------------------------------

    @classmethod
    def from_env(cls) -> "SnowflakeConnector":
        """Construct a connector from standard environment variables.

        Required env vars::

            SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD,
            SNOWFLAKE_DATABASE, SNOWFLAKE_WAREHOUSE, SNOWFLAKE_ROLE

        Returns:
            Configured :class:`SnowflakeConnector` instance.

        Raises:
            :class:`SnowflakeConnectionError`: If any required variable is absent.
        """
        required = {
            "SNOWFLAKE_ACCOUNT",
            "SNOWFLAKE_USER",
            "SNOWFLAKE_PASSWORD",
            "SNOWFLAKE_DATABASE",
            "SNOWFLAKE_WAREHOUSE",
            "SNOWFLAKE_ROLE",
        }
        missing = [k for k in required if not os.getenv(k)]
        if missing:
            raise SnowflakeConnectionError(
                f"Missing required Snowflake environment variables: {missing}"
            )

        return cls(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            database=os.environ["SNOWFLAKE_DATABASE"],
            warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
            role=os.environ["SNOWFLAKE_ROLE"],
            schema=os.getenv("SNOWFLAKE_SCHEMA", "PUBLIC"),
        )

    # ------------------------------------------------------------------
    # Engine management
    # ------------------------------------------------------------------

    @property
    def engine(self) -> Engine:
        """Return the underlying SQLAlchemy engine, creating it on first access."""
        if self._engine is None:
            self._engine = self._build_engine()
        return self._engine

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        reraise=True,
    )
    def _build_engine(self) -> Engine:
        """Build a SQLAlchemy engine with retry on transient network errors."""
        connection_string = (
            f"snowflake://{self._user}:{self._password}@{self._account}"
            f"/{self._database}/{self._schema}"
            f"?warehouse={self._warehouse}&role={self._role}"
        )
        logger.info(
            "Building Snowflake engine",
            extra={
                "account": self._account,
                "database": self._database,
                "schema": self._schema,
                "warehouse": self._warehouse,
                "role": self._role,
            },
        )
        engine = create_engine(
            connection_string,
            pool_size=self._pool_size,
            max_overflow=self._max_overflow,
            pool_pre_ping=True,
        )
        return engine

    @contextmanager
    def get_connection(self) -> Generator[sqlalchemy.engine.Connection, None, None]:
        """Context manager that yields a raw SQLAlchemy connection.

        Yields:
            An active :class:`sqlalchemy.engine.Connection`.
        """
        with self.engine.connect() as conn:
            yield conn

    # ------------------------------------------------------------------
    # Query helpers
    # ------------------------------------------------------------------

    def execute(self, sql: str, params: Optional[dict[str, Any]] = None) -> list[dict[str, Any]]:
        """Execute a SQL statement and return results as a list of dicts.

        Args:
            sql: Raw SQL string (use ``:param`` style placeholders).
            params: Optional mapping of bind parameters.

        Returns:
            List of row dicts; empty list for DDL/DML statements.
        """
        with self.get_connection() as conn:
            result = conn.execute(text(sql), params or {})
            try:
                return [dict(row._mapping) for row in result]
            except Exception:
                return []

    def read_dataframe(self, sql: str, params: Optional[dict[str, Any]] = None) -> pd.DataFrame:
        """Execute a SELECT and return results as a DataFrame.

        Args:
            sql: SELECT statement.
            params: Optional bind parameters.

        Returns:
            :class:`~pandas.DataFrame` of query results.
        """
        with self.get_connection() as conn:
            return pd.read_sql(text(sql), conn, params=params)

    def write_dataframe(
        self,
        df: pd.DataFrame,
        table: str,
        schema: Optional[str] = None,
        if_exists: str = "append",
        chunksize: int = 10_000,
    ) -> None:
        """Write a DataFrame to a Snowflake table using pandas ``to_sql``.

        Args:
            df: DataFrame to write.
            table: Target table name (case-insensitive in Snowflake).
            schema: Schema override; falls back to the connector's default schema.
            if_exists: Behaviour when the table exists: ``'append'``, ``'replace'``,
                or ``'fail'``.
            chunksize: Number of rows per INSERT batch.
        """
        target_schema = schema or self._schema
        logger.info(
            "Writing DataFrame to Snowflake",
            extra={"table": f"{target_schema}.{table}", "rows": len(df), "if_exists": if_exists},
        )
        df.to_sql(
            name=table.lower(),
            con=self.engine,
            schema=target_schema.lower(),
            if_exists=if_exists,
            index=False,
            chunksize=chunksize,
            method="multi",
        )
        logger.info("DataFrame write complete", extra={"table": f"{target_schema}.{table}"})

    def dispose(self) -> None:
        """Release all pooled connections and dispose of the engine."""
        if self._engine:
            self._engine.dispose()
            self._engine = None
            logger.debug("Snowflake engine disposed")
