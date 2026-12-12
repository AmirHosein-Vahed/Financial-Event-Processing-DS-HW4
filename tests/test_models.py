"""Unit tests for FinancialEvent validation, serialization, and balance delta logic."""

import json
import unittest
from decimal import Decimal

from services.common.models import (
    EventType,
    EventValidationError,
    FinancialEvent,
    TransactionStatus,
    parse_financial_event,
)


class TestFinancialEventModels(unittest.TestCase):
    def test_valid_deposit_and_delta(self) -> None:
        ev = FinancialEvent(
            account_id="ACC-100",
            event_type=EventType.DEPOSIT,
            amount=Decimal("250.50"),
            currency="usd",
        )
        self.assertEqual(ev.currency, "USD")
        self.assertEqual(ev.signed_balance_delta(), Decimal("250.50"))

    def test_valid_withdrawal_and_transfer_deltas(self) -> None:
        w = FinancialEvent(account_id="ACC-100", event_type=EventType.WITHDRAWAL, amount=Decimal("75.00"))
        self.assertEqual(w.signed_balance_delta(), Decimal("-75.00"))

        t = FinancialEvent(
            account_id="ACC-100",
            target_account_id="ACC-200",
            event_type=EventType.TRANSFER,
            amount=Decimal("100.00"),
        )
        self.assertEqual(t.signed_balance_delta(), Decimal("-100.00"))

    def test_non_completed_status_has_zero_delta(self) -> None:
        ev = FinancialEvent(
            account_id="ACC-100",
            event_type=EventType.DEPOSIT,
            amount=Decimal("500.00"),
            status=TransactionStatus.FAILED,
        )
        self.assertEqual(ev.signed_balance_delta(), Decimal("0.00"))

    def test_roundtrip_kafka_json(self) -> None:
        ev = FinancialEvent(
            event_id="evt-123",
            account_id="ACC-001",
            event_type=EventType.DEPOSIT,
            amount=Decimal("42.10"),
            sequence_no=5,
        )
        parsed = parse_financial_event(ev.to_kafka_json())
        self.assertEqual(parsed.event_id, "evt-123")
        self.assertEqual(parsed.amount, Decimal("42.10"))
        self.assertEqual(parsed.sequence_no, 5)

    def test_invalid_payloads_raise_validation_error(self) -> None:
        with self.assertRaises(EventValidationError):
            parse_financial_event(b"{malformed json")

        with self.assertRaises(EventValidationError):
            parse_financial_event(
                json.dumps(
                    {
                        "account_id": "ACC-1",
                        "event_type": "DEPOSIT",
                        "amount": "-10.00",
                        "currency": "USD",
                    }
                ).encode()
            )

        with self.assertRaises(EventValidationError):
            parse_financial_event(
                json.dumps(
                    {
                        "account_id": "ACC-1",
                        "event_type": "TRANSFER",
                        "amount": "100.00",
                        "currency": "USD",
                    }
                ).encode()
            )

        with self.assertRaises(EventValidationError):
            parse_financial_event(
                json.dumps(
                    {
                        "account_id": "ACC-1",
                        "event_type": "DEPOSIT",
                        "amount": "100.00",
                        "currency": "INVALID",
                    }
                ).encode()
            )


if __name__ == "__main__":
    unittest.main()
