"""Unit tests for Fraud Detection scoring rules."""

import sys
import unittest
from decimal import Decimal
from pathlib import Path

# Add fraud-consumer module directory to import path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "fraud-consumer"))

from rules import evaluate_fraud  # noqa: E402
from services.common.models import EventType, FinancialEvent, TransactionStatus  # noqa: E402


class TestFraudRules(unittest.TestCase):
    def test_low_risk_normal_deposit(self) -> None:
        ev = FinancialEvent(account_id="ACC-1", event_type=EventType.DEPOSIT, amount=Decimal("150.00"))
        res = evaluate_fraud(ev, recent_txn_count=1)
        self.assertFalse(res.flagged)
        self.assertEqual(res.severity, "LOW")
        self.assertEqual(res.risk_score, 0)

    def test_high_value_transaction_flagged(self) -> None:
        ev = FinancialEvent(account_id="ACC-1", event_type=EventType.WITHDRAWAL, amount=Decimal("15000.00"))
        res = evaluate_fraud(ev, recent_txn_count=0, high_amount_threshold=10000.0)
        self.assertTrue(res.flagged)
        self.assertEqual(res.severity, "HIGH")
        self.assertGreaterEqual(res.risk_score, 60)

    def test_critical_combined_signals(self) -> None:
        ev = FinancialEvent(
            account_id="ACC-1",
            target_account_id="ACC-2",
            event_type=EventType.TRANSFER,
            amount=Decimal("20000.00"),
            status=TransactionStatus.FAILED,
            metadata={"country": "OFFSHORE"},
        )
        res = evaluate_fraud(ev, recent_txn_count=7, high_amount_threshold=10000.0, velocity_max_txns=5)
        self.assertTrue(res.flagged)
        self.assertEqual(res.severity, "CRITICAL")
        self.assertEqual(res.risk_score, 100)
        self.assertGreaterEqual(len(res.reasons), 4)


if __name__ == "__main__":
    unittest.main()
