"""Pure-Python fraud scoring rules for real-time transaction evaluation."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from services.common.models import EventType, FinancialEvent, TransactionStatus

HIGH_RISK_COUNTRIES = {"KP", "IR", "SY", "MM", "OFFSHORE"}


@dataclass(frozen=True)
class FraudEvaluation:
    risk_score: int
    flagged: bool
    severity: str
    reasons: list[str]


def evaluate_fraud(
    event: FinancialEvent,
    recent_txn_count: int,
    high_amount_threshold: float = 10000.0,
    velocity_max_txns: int = 5,
) -> FraudEvaluation:
    """Evaluate fraud signals and return deterministic risk score, severity, and reasons."""
    score = 0
    reasons: list[str] = []

    if event.amount >= Decimal(str(high_amount_threshold)):
        score += 60
        reasons.append(f"HIGH_AMOUNT(>={high_amount_threshold:.2f})")

    if event.event_type == EventType.TRANSFER and event.amount >= Decimal("5000.00"):
        score += 20
        reasons.append("LARGE_TRANSFER(>=5000.00)")

    if recent_txn_count >= velocity_max_txns:
        score += 40
        reasons.append(f"HIGH_VELOCITY({recent_txn_count}_txns_in_window)")

    if event.status == TransactionStatus.FAILED:
        score += 25
        reasons.append("FAILED_TRANSACTION_STATUS")

    country = str(event.metadata.get("country", "")).upper()
    if country in HIGH_RISK_COUNTRIES:
        score += 50
        reasons.append(f"HIGH_RISK_JURISDICTION({country})")

    if score >= 80:
        severity = "CRITICAL"
    elif score >= 60:
        severity = "HIGH"
    elif score >= 40:
        severity = "MEDIUM"
    else:
        severity = "LOW"

    return FraudEvaluation(
        risk_score=min(score, 100),
        flagged=score >= 50,
        severity=severity,
        reasons=reasons,
    )
