"""Canonical financial transaction event schema and strict validation."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field, ValidationError, field_validator, model_validator


class EventType(str, Enum):
    DEPOSIT = "DEPOSIT"
    WITHDRAWAL = "WITHDRAWAL"
    TRANSFER = "TRANSFER"
    STATUS_CHANGE = "STATUS_CHANGE"


class TransactionStatus(str, Enum):
    PENDING = "PENDING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    REVERSED = "REVERSED"


VALID_CURRENCIES = {"USD", "EUR", "GBP", "IRR", "JPY", "CAD", "AUD"}


class EventValidationError(ValueError):
    """Raised when a raw Kafka message cannot be parsed or fails domain validation."""


class FinancialEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    transaction_id: str = Field(default_factory=lambda: f"txn-{uuid.uuid4().hex[:12]}")
    account_id: str = Field(..., min_length=1, max_length=64)
    target_account_id: Optional[str] = Field(default=None, max_length=64)
    event_type: EventType
    amount: Decimal
    currency: str = Field(default="USD", min_length=3, max_length=8)
    status: TransactionStatus = Field(default=TransactionStatus.COMPLETED)
    sequence_no: Optional[int] = Field(default=None, ge=0)
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("account_id")
    @classmethod
    def validate_account_id(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("account_id must not be blank")
        return cleaned

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, v: str) -> str:
        code = v.strip().upper()
        if code not in VALID_CURRENCIES:
            raise ValueError(f"unsupported currency '{v}'; allowed: {sorted(VALID_CURRENCIES)}")
        return code

    @field_validator("amount", mode="before")
    @classmethod
    def validate_amount(cls, v: Any) -> Decimal:
        try:
            dec = Decimal(str(v))
        except (InvalidOperation, ValueError, TypeError) as exc:
            raise ValueError(f"invalid decimal amount: {v!r}") from exc
        if dec.is_nan() or dec.is_infinite():
            raise ValueError("amount must be a finite number")
        return dec.quantize(Decimal("0.01"))

    @model_validator(mode="after")
    def validate_business_rules(self) -> "FinancialEvent":
        if self.event_type != EventType.STATUS_CHANGE and self.amount <= Decimal("0.00"):
            raise ValueError(f"amount must be > 0 for {self.event_type.value}, got {self.amount}")
        if self.event_type == EventType.STATUS_CHANGE and self.amount < Decimal("0.00"):
            raise ValueError(f"amount must be >= 0 for STATUS_CHANGE, got {self.amount}")
        if self.event_type == EventType.TRANSFER:
            if not self.target_account_id or not self.target_account_id.strip():
                raise ValueError("TRANSFER events require a non-empty target_account_id")
            if self.target_account_id.strip() == self.account_id:
                raise ValueError("TRANSFER target_account_id cannot equal account_id")
        return self

    def signed_balance_delta(self) -> Decimal:
        """Signed financial impact on account_id for COMPLETED transactions."""
        if self.status != TransactionStatus.COMPLETED:
            return Decimal("0.00")
        if self.event_type == EventType.DEPOSIT:
            return self.amount
        if self.event_type in (EventType.WITHDRAWAL, EventType.TRANSFER):
            return -self.amount
        return Decimal("0.00")

    def to_kafka_json(self) -> bytes:
        return self.model_dump_json().encode("utf-8")


def parse_financial_event(raw_bytes: bytes | str) -> FinancialEvent:
    """Decode and strictly validate raw Kafka bytes; raise EventValidationError on any failure."""
    if raw_bytes is None:
        raise EventValidationError("Empty (null) Kafka message payload")
    try:
        text = raw_bytes.decode("utf-8") if isinstance(raw_bytes, (bytes, bytearray)) else str(raw_bytes)
    except UnicodeDecodeError as exc:
        raise EventValidationError(f"Invalid UTF-8 payload: {exc}") from exc

    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise EventValidationError(f"Malformed JSON payload: {exc}") from exc

    if not isinstance(payload, dict):
        raise EventValidationError(f"Expected JSON object, got {type(payload).__name__}")

    try:
        return FinancialEvent.model_validate(payload)
    except ValidationError as exc:
        errors = "; ".join(f"{'.'.join(str(x) for x in e['loc'])}: {e['msg']}" for e in exc.errors())
        raise EventValidationError(f"Schema validation failed: {errors}") from exc
