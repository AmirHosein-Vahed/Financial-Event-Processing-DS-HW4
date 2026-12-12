"""Financial Analytics Consumer Service (Consumer Group: financial-analytics-group)."""

from __future__ import annotations

import logging
import threading
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import PlainTextResponse

from services.common.config import load_config
from services.common.db import DatabasePool
from services.common.kafka_utils import ReliableConsumerRunner
from services.common.logging_utils import setup_logging
from services.common.metrics import ServiceMetrics
from services.common.models import EventType, FinancialEvent, TransactionStatus

config = load_config("analytics-consumer", default_group_id="financial-analytics-group")
logger = setup_logging(config.service_name, config.pod_name, config.log_level)
metrics = ServiceMetrics(config.service_name, config.pod_name, config.consumer_group_id)
db = DatabasePool(config, logger)
runner: ReliableConsumerRunner | None = None
worker_thread: threading.Thread | None = None


def handle_analytics_event(event: FinancialEvent, partition: int, offset: int) -> bool:
    """
    Idempotently persist event and update per-account financial aggregates in ONE DB transaction.
    Returns True if newly processed, False if event_id was already applied (duplicate/replay).
    """
    with db.connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO analytics_processed_events (
                    event_id, transaction_id, account_id, target_account_id,
                    event_type, amount, currency, status, sequence_no,
                    kafka_topic, kafka_partition, kafka_offset,
                    processed_by_pod, event_timestamp
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                (
                    event.event_id,
                    event.transaction_id,
                    event.account_id,
                    event.target_account_id,
                    event.event_type.value,
                    event.amount,
                    event.currency,
                    event.status.value,
                    event.sequence_no,
                    config.transactions_topic,
                    partition,
                    offset,
                    config.pod_name,
                    event.timestamp,
                ),
            )
            if cur.fetchone() is None:
                return False

            dep = Decimal("0.00")
            wdr = Decimal("0.00")
            tout = Decimal("0.00")
            delta = event.signed_balance_delta()

            if event.status == TransactionStatus.COMPLETED:
                if event.event_type == EventType.DEPOSIT:
                    dep = event.amount
                elif event.event_type == EventType.WITHDRAWAL:
                    wdr = event.amount
                elif event.event_type == EventType.TRANSFER:
                    tout = event.amount

            cur.execute(
                """
                INSERT INTO account_analytics (
                    account_id, total_deposits, total_withdrawals,
                    total_transfers_out, total_transfers_in, net_balance,
                    event_count, last_event_id, last_kafka_offset, updated_at
                ) VALUES (%s, %s, %s, %s, 0.00, %s, 1, %s, %s, NOW())
                ON CONFLICT (account_id) DO UPDATE SET
                    total_deposits      = account_analytics.total_deposits + EXCLUDED.total_deposits,
                    total_withdrawals   = account_analytics.total_withdrawals + EXCLUDED.total_withdrawals,
                    total_transfers_out = account_analytics.total_transfers_out + EXCLUDED.total_transfers_out,
                    net_balance         = account_analytics.net_balance + EXCLUDED.net_balance,
                    event_count         = account_analytics.event_count + 1,
                    last_event_id       = EXCLUDED.last_event_id,
                    last_kafka_offset   = EXCLUDED.last_kafka_offset,
                    updated_at          = NOW()
                """,
                (
                    event.account_id,
                    dep,
                    wdr,
                    tout,
                    delta,
                    event.event_id,
                    offset,
                ),
            )

            # Credit target account for completed transfers
            if event.status == TransactionStatus.COMPLETED and event.event_type == EventType.TRANSFER and event.target_account_id:
                cur.execute(
                    """
                    INSERT INTO account_analytics (
                        account_id, total_deposits, total_withdrawals,
                        total_transfers_out, total_transfers_in, net_balance,
                        event_count, last_event_id, last_kafka_offset, updated_at
                    ) VALUES (%s, 0.00, 0.00, 0.00, %s, %s, 1, %s, %s, NOW())
                    ON CONFLICT (account_id) DO UPDATE SET
                        total_transfers_in = account_analytics.total_transfers_in + EXCLUDED.total_transfers_in,
                        net_balance        = account_analytics.net_balance + EXCLUDED.net_balance,
                        event_count        = account_analytics.event_count + 1,
                        last_event_id      = EXCLUDED.last_event_id,
                        last_kafka_offset  = EXCLUDED.last_kafka_offset,
                        updated_at         = NOW()
                    """,
                    (
                        event.target_account_id,
                        event.amount,
                        event.amount,
                        event.event_id,
                        offset,
                    ),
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
        handler=handle_analytics_event,
    )
    worker_thread = threading.Thread(target=runner.run_forever, name="analytics-kafka-loop", daemon=True)
    worker_thread.start()
    yield
    if runner is not None:
        runner.stop()
    if worker_thread is not None:
        worker_thread.join(timeout=10.0)
    db.close()


app = FastAPI(title="Financial Analytics Consumer", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, Any]:
    return {"status": "ok", "service": config.service_name, "pod": config.pod_name}


@app.get("/ready")
def ready() -> dict[str, Any]:
    if not metrics.ready or not db.health_check():
        raise HTTPException(status_code=503, detail="Analytics consumer not ready")
    return {"status": "ready", "assigned_partitions": metrics.snapshot()["assigned_partitions"]}


@app.get("/stats")
def stats() -> dict[str, Any]:
    return metrics.snapshot()


@app.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics() -> str:
    return metrics.render_prometheus()
