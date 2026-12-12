"""Fraud Detection Consumer Service (Consumer Group: fraud-detection-group)."""

from __future__ import annotations

import logging
import threading
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import PlainTextResponse

from rules import evaluate_fraud
from services.common.config import load_config
from services.common.db import DatabasePool
from services.common.kafka_utils import ReliableConsumerRunner
from services.common.logging_utils import log_event, setup_logging
from services.common.metrics import ServiceMetrics
from services.common.models import FinancialEvent

config = load_config("fraud-consumer", default_group_id="fraud-detection-group")
logger = setup_logging(config.service_name, config.pod_name, config.log_level)
metrics = ServiceMetrics(config.service_name, config.pod_name, config.consumer_group_id)
db = DatabasePool(config, logger)
runner: ReliableConsumerRunner | None = None
worker_thread: threading.Thread | None = None


def handle_fraud_event(event: FinancialEvent, partition: int, offset: int) -> bool:
    """
    Idempotently evaluate fraud rules and persist alerts in PostgreSQL.
    Returns True if newly processed, False if event_id was already seen.
    """
    with db.connection() as conn:
        with conn.cursor() as cur:
            # Check velocity within window before inserting
            cur.execute(
                """
                SELECT COUNT(*)
                FROM fraud_processed_events
                WHERE account_id = %s
                  AND event_timestamp >= (%s - (%s || ' seconds')::INTERVAL)
                """,
                (event.account_id, event.timestamp, config.fraud_velocity_window_sec),
            )
            recent_count = int(cur.fetchone()[0])

            evaluation = evaluate_fraud(
                event=event,
                recent_txn_count=recent_count,
                high_amount_threshold=config.fraud_high_amount_threshold,
                velocity_max_txns=config.fraud_velocity_max_txns,
            )

            cur.execute(
                """
                INSERT INTO fraud_processed_events (
                    event_id, transaction_id, account_id, event_type, amount,
                    kafka_partition, kafka_offset, processed_by_pod,
                    risk_score, flagged, event_timestamp
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                (
                    event.event_id,
                    event.transaction_id,
                    event.account_id,
                    event.event_type.value,
                    event.amount,
                    partition,
                    offset,
                    config.pod_name,
                    evaluation.risk_score,
                    evaluation.flagged,
                    event.timestamp,
                ),
            )
            if cur.fetchone() is None:
                return False

            if evaluation.flagged:
                cur.execute(
                    """
                    INSERT INTO fraud_alerts (
                        event_id, transaction_id, account_id, event_type, amount,
                        risk_score, severity, reasons, kafka_partition, kafka_offset,
                        processed_by_pod
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    (
                        event.event_id,
                        event.transaction_id,
                        event.account_id,
                        event.event_type.value,
                        event.amount,
                        evaluation.risk_score,
                        evaluation.severity,
                        ", ".join(evaluation.reasons),
                        partition,
                        offset,
                        config.pod_name,
                    ),
                )
                log_event(
                    logger,
                    logging.WARNING,
                    "Fraud alert raised",
                    event_id=event.event_id,
                    account_id=event.account_id,
                    amount=str(event.amount),
                    risk_score=evaluation.risk_score,
                    severity=evaluation.severity,
                    reasons=evaluation.reasons,
                )
    return True


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global runner, worker_thread
    db.connect_with_retry()
    runner = ReliableConsumerRunner(
        config=config,
        db=db,
        metrics=metrics,
        logger=logger,
        handler=handle_fraud_event,
    )
    worker_thread = threading.Thread(target=runner.run_forever, name="fraud-kafka-loop", daemon=True)
    worker_thread.start()
    yield
    if runner is not None:
        runner.stop()
    if worker_thread is not None:
        worker_thread.join(timeout=10.0)
    db.close()


app = FastAPI(title="Fraud Detection Consumer", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, Any]:
    return {"status": "ok", "service": config.service_name, "pod": config.pod_name}


@app.get("/ready")
def ready() -> dict[str, Any]:
    if not metrics.ready or not db.health_check():
        raise HTTPException(status_code=503, detail="Fraud consumer not ready")
    return {"status": "ready", "assigned_partitions": metrics.snapshot()["assigned_partitions"]}


@app.get("/stats")
def stats() -> dict[str, Any]:
    return metrics.snapshot()


@app.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics() -> str:
    return metrics.render_prometheus()
