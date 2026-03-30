"""Tests for the transaction ingestion Pydantic schemas."""

from __future__ import annotations

from decimal import Decimal

import pytest

from src.ingestion.schemas import (
    Currency,
    TransactionEvent,
    TransactionStatus,
    TransactionType,
)


class TestTransactionEvent:
    """Validates that TransactionEvent enforces the expected business rules."""

    def _minimal_payload(self, **overrides: object) -> dict:
        base = {
            "customer_id": "CUST-0001",
            "merchant_id": "MER-0001",
            "transaction_type": "purchase",
            "amount": "47.82",
            "currency": "GBP",
        }
        base.update(overrides)
        return base

    def test_valid_transaction_is_accepted(self) -> None:
        event = TransactionEvent(**self._minimal_payload())
        assert event.customer_id == "CUST-0001"
        assert event.amount == Decimal("47.82")
        assert event.currency == Currency.GBP

    def test_amount_zero_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="greater than zero"):
            TransactionEvent(**self._minimal_payload(amount="0"))

    def test_negative_amount_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="greater than zero"):
            TransactionEvent(**self._minimal_payload(amount="-10.00"))

    def test_invalid_currency_is_rejected(self) -> None:
        with pytest.raises(ValueError):
            TransactionEvent(**self._minimal_payload(currency="XYZ"))

    def test_invalid_transaction_type_is_rejected(self) -> None:
        with pytest.raises(ValueError):
            TransactionEvent(**self._minimal_payload(transaction_type="crypto_swap"))

    def test_refund_without_merchant_id_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="merchant_id"):
            TransactionEvent(
                customer_id="CUST-0001",
                merchant_id=None,
                transaction_type=TransactionType.REFUND,
                amount="25.00",
                currency=Currency.GBP,
            )

    def test_refund_with_merchant_id_is_accepted(self) -> None:
        event = TransactionEvent(
            customer_id="CUST-0001",
            merchant_id="MER-0001",
            transaction_type=TransactionType.REFUND,
            amount="25.00",
            currency=Currency.GBP,
        )
        assert event.transaction_type == TransactionType.REFUND

    def test_invalid_card_last_four_is_rejected(self) -> None:
        with pytest.raises(ValueError):
            TransactionEvent(**self._minimal_payload(card_last_four="AB12"))

    def test_valid_card_last_four_is_accepted(self) -> None:
        event = TransactionEvent(**self._minimal_payload(card_last_four="1234"))
        assert event.card_last_four == "1234"

    def test_invalid_ip_address_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="Invalid IP address"):
            TransactionEvent(**self._minimal_payload(ip_address="not-an-ip"))

    def test_valid_ipv4_is_accepted(self) -> None:
        event = TransactionEvent(**self._minimal_payload(ip_address="192.168.1.1"))
        assert event.ip_address == "192.168.1.1"

    def test_default_status_is_pending(self) -> None:
        event = TransactionEvent(**self._minimal_payload())
        assert event.status == TransactionStatus.PENDING

    def test_transfer_without_merchant_id_is_accepted(self) -> None:
        event = TransactionEvent(
            customer_id="CUST-0001",
            merchant_id=None,
            transaction_type=TransactionType.TRANSFER,
            amount="100.00",
            currency=Currency.GBP,
        )
        assert event.merchant_id is None

    def test_transaction_id_auto_generated(self) -> None:
        event = TransactionEvent(**self._minimal_payload())
        assert event.transaction_id is not None

    def test_all_supported_currencies_are_accepted(self) -> None:
        for currency in Currency:
            event = TransactionEvent(**self._minimal_payload(currency=currency.value))
            assert event.currency == currency
