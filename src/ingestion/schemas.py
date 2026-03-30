"""Pydantic models for financial transaction ingestion validation.

These schemas enforce a strict contract at the API boundary so that invalid
or malformed events are rejected before touching the storage layer.
"""

from __future__ import annotations

import re
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, field_validator, model_validator


class TransactionType(str, Enum):
    """Supported transaction types across payment rails."""

    PURCHASE = "purchase"
    REFUND = "refund"
    TRANSFER = "transfer"
    WITHDRAWAL = "withdrawal"
    DEPOSIT = "deposit"


class TransactionStatus(str, Enum):
    """Lifecycle status of a transaction."""

    PENDING = "pending"
    AUTHORISED = "authorised"
    SETTLED = "settled"
    DECLINED = "declined"
    REVERSED = "reversed"


class Currency(str, Enum):
    """ISO 4217 currency codes accepted by the pipeline."""

    GBP = "GBP"
    USD = "USD"
    EUR = "EUR"
    AUD = "AUD"
    CAD = "CAD"
    JPY = "JPY"
    CHF = "CHF"


class TransactionEvent(BaseModel):
    """A single real-time transaction event from a payment processor.

    Attributes:
        transaction_id: Globally unique identifier for this transaction.
        customer_id: Reference to the originating customer account.
        merchant_id: Reference to the merchant (null for peer transfers).
        transaction_type: Classification of the payment rail used.
        amount: Transaction value in the specified currency (must be positive).
        currency: ISO 4217 currency code.
        status: Current lifecycle status reported by the processor.
        timestamp: UTC timestamp of when the transaction was initiated.
        description: Free-text description provided by the processor.
        card_last_four: Last four digits of the card used (if applicable).
        ip_address: Client IP at time of authorisation (for fraud signals).
        device_fingerprint: Hashed device identifier (optional, for fraud signals).
        metadata: Arbitrary key-value pairs from the upstream processor.
        correlation_id: Optional tracing ID; generated automatically if absent.
    """

    transaction_id: UUID = Field(default_factory=uuid4)
    customer_id: str = Field(..., min_length=1, max_length=64)
    merchant_id: Optional[str] = Field(None, max_length=64)
    transaction_type: TransactionType
    amount: Decimal = Field(..., gt=0, decimal_places=2)
    currency: Currency
    status: TransactionStatus = TransactionStatus.PENDING
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    description: Optional[str] = Field(None, max_length=500)
    card_last_four: Optional[str] = Field(None, pattern=r"^\d{4}$")
    ip_address: Optional[str] = None
    device_fingerprint: Optional[str] = Field(None, max_length=128)
    metadata: dict[str, str] = Field(default_factory=dict)
    correlation_id: Optional[str] = Field(None, max_length=64)

    @field_validator("amount", mode="before")
    @classmethod
    def amount_must_be_positive(cls, v: object) -> object:
        """Reject zero and negative amounts at the boundary."""
        val = Decimal(str(v))
        if val <= 0:
            raise ValueError("Transaction amount must be greater than zero")
        return val

    @field_validator("ip_address", mode="before")
    @classmethod
    def validate_ip_address(cls, v: object) -> object:
        """Basic IPv4/IPv6 format check."""
        if v is None:
            return v
        ip_str = str(v)
        ipv4 = re.compile(r"^(\d{1,3}\.){3}\d{1,3}$")
        ipv6 = re.compile(r"^[0-9a-fA-F:]+$")
        if not (ipv4.match(ip_str) or ipv6.match(ip_str)):
            raise ValueError(f"Invalid IP address format: {ip_str}")
        return ip_str

    @model_validator(mode="after")
    def refund_must_reference_merchant(self) -> "TransactionEvent":
        """Refunds must always have an associated merchant_id."""
        if self.transaction_type == TransactionType.REFUND and not self.merchant_id:
            raise ValueError("Refund transactions must include a merchant_id")
        return self

    model_config = {"json_encoders": {Decimal: str, UUID: str}}


class BatchUploadResponse(BaseModel):
    """Response model for batch file upload endpoint."""

    filename: str
    rows_received: int
    rows_rejected: int
    landing_path: str
    correlation_id: str


class TransactionResponse(BaseModel):
    """Response model for single transaction ingestion."""

    transaction_id: str
    status: str
    correlation_id: str
    message: str
