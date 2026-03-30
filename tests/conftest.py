"""Shared pytest fixtures for the financial transaction pipeline test suite."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Generator

import pandas as pd
import pytest


@pytest.fixture(autouse=True)
def _set_env_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    """Set dummy environment variables so modules can be imported without real credentials."""
    vars_to_set = {
        "SNOWFLAKE_ACCOUNT": "test_account.eu-west-1",
        "SNOWFLAKE_USER": "test_user",
        "SNOWFLAKE_PASSWORD": "test_password",
        "SNOWFLAKE_DATABASE": "test_db",
        "SNOWFLAKE_WAREHOUSE": "TEST_WH",
        "SNOWFLAKE_ROLE": "TEST_ROLE",
        "SNOWFLAKE_SCHEMA": "RAW",
        "LOG_LEVEL": "WARNING",
    }
    for key, value in vars_to_set.items():
        monkeypatch.setenv(key, value)


@pytest.fixture
def temp_landing_zone() -> Generator[Path, None, None]:
    """Create a temporary directory to act as the landing zone."""
    with tempfile.TemporaryDirectory() as tmpdir:
        zone = Path(tmpdir) / "landing"
        zone.mkdir(parents=True)
        yield zone


@pytest.fixture
def sample_transactions_df() -> pd.DataFrame:
    """Return a minimal valid transactions DataFrame."""
    return pd.DataFrame(
        {
            "transaction_id": [
                "a1b2c3d4-0001-4e5f-8a9b-000000000001",
                "a1b2c3d4-0002-4e5f-8a9b-000000000002",
            ],
            "customer_id": ["CUST-0001", "CUST-0002"],
            "merchant_id": ["MER-0001", "MER-0002"],
            "transaction_type": ["purchase", "purchase"],
            "amount": ["47.82", "12.50"],
            "currency": ["GBP", "USD"],
            "status": ["settled", "authorised"],
            "timestamp": ["2025-01-03T08:14:22Z", "2025-01-03T09:01:05Z"],
            "description": ["Weekly grocery shop", "Amazon order"],
            "card_last_four": ["4291", "8834"],
        }
    )


@pytest.fixture
def sample_merchants_df() -> pd.DataFrame:
    """Return a minimal valid merchants DataFrame."""
    return pd.DataFrame(
        {
            "merchant_id": ["MER-0001", "MER-0002"],
            "merchant_name": ["Tesco PLC", "Amazon UK"],
            "category_code": ["5411", "5999"],
            "country_code": ["GB", "GB"],
            "onboarded_at": ["2022-03-15", "2021-11-01"],
        }
    )


@pytest.fixture
def sample_customers_df() -> pd.DataFrame:
    """Return a minimal valid customers DataFrame."""
    return pd.DataFrame(
        {
            "customer_id": ["CUST-0001", "CUST-0002"],
            "first_name": ["James", "Sophie"],
            "last_name": ["Harrison", "Clarke"],
            "email": ["james@example.com", "sophie@example.com"],
            "country_code": ["GB", "GB"],
            "created_at": ["2021-02-14T09:23:00Z", "2020-11-30T14:05:00Z"],
        }
    )
