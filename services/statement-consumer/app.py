"""Transaction Statement Consumer Service (Consumer Group: transaction-statement-group)."""

from __future__ import annotations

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
from services.common.models import FinancialEvent

config = load_config("statement-consumer", default_group_id="transaction-statement-group")
logger = setup_logging(config.service_name, config.pod_name, config.log_level)
metrics = ServiceMetrics(config.service_name, config.pod_name, config.consumer_group_id)
db = DatabasePool(config, logger)
runner: ReliableConsumerRunner | None = None
worker_thread: threading.Thread | None = None


def handle_statement_event(event: FinancialEvent, partition: int, offset: int) -> bool:
    """
    Idempotently append an ordered statement entry with running balance per account.
    Uses PostgreSQL advisory lock per account_id inside the transaction so concurrent
    partitions/replays never race on running_balance calculation.
    """
    with db.connection() as conn:
        with conn.cursor() as cur:
            # Check idempotency early
            cur.execute("SELECT 1 FROM statement_entries WHERE event_id = %s", (event.event_id,))
            if cur.fetchone() is not None:
                return False

            # Serialize per-account running balance read+write
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (event.account_id,))

            # Re-check after lock
            cur.execute("SELECT 1 FROM statement_entries WHERE event_id = %s", (event.event_id,))
            if cur.fetchone() is not None:
                return False

            cur.execute(
                """
                SELECT running_balance
                FROM statement_entries
                WHERE account_id = %s
                ORDER BY id DESC
                LIMIT 1
                """,
                (event.account_id,),
            )
            row = cur.fetchone()
            prev_balance = Decimal(str(row[0])) if row is not None else Decimal("0.00")
            delta = event.signed_balance_delta()
            new_balance = prev_balance + delta

            cur.execute(
                """
                INSERT INTO statement_entries (
                    event_id, transaction_id, account_id, target_account_id,
                    event_type, amount, signed_delta, running_balance,
                    currency, status, sequence_no, kafka_partition,
                    kafka_offset, processed_by_pod, event_timestamp
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING id
                """,
                (
                    event.event_id,
                    event.transaction_id,
                    event.account_id,
                    event.target_account_id,
                    event.event_type.value,
                    event.amount,
                    delta,
                    new_balance,
                    event.currency,
                    event.status.value,
                    event.sequence_no,
                    partition,
                    offset,
                    config.pod_name,
                    event.timestamp,
                ),
            )
            return cur.fetchone() is not None


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global runner, worker_thread
    db.connect_with_retry()
    runner = ReliableConsumerRunner(
        config=config,
        db=db,
        metrics=metrics,
        logger=logger,
        handler=handle_statement_event,
    )
    worker_thread = threading.Thread(target=runner.run_forever, name="statement-kafka-loop", daemon=True)
    worker_thread.start()
    yield
    if runner is not None:
        runner.stop()
    if worker_thread is not None:
        worker_thread.join(timeout=10.0)
    db.close()


app = FastAPI(title="Transaction Statement Consumer", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, Any]:
    return {"status": "ok", "service": config.service_name, "pod": config.pod_name}


@app.get("/ready")
def ready() -> dict[str, Any]:
    if not metrics.ready or not db.health_check():
        raise HTTPException(status_code=503, detail="Statement consumer not ready")
    return {"status": "ready", "assigned_partitions": metrics.snapshot()["assigned_partitions"]}


@app.get("/stats")
def stats() -> dict[str, Any]:
    return metrics.snapshot()


@app.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics() -> str:
    return metrics.render_prometheus()
