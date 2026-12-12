"""Financial Transaction Event Producer Service (FastAPI + Confluent Kafka)."""

from __future__ import annotations

import json
import logging
import random
import threading
import time
import uuid
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any, Optional

from confluent_kafka import KafkaError, Message, Producer
from fastapi import FastAPI, HTTPException
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field

from services.common.config import load_config
from services.common.kafka_utils import build_producer
from services.common.logging_utils import log_event, setup_logging
from services.common.metrics import ServiceMetrics
from services.common.models import EventType, FinancialEvent, TransactionStatus

config = load_config("producer")
logger = setup_logging(config.service_name, config.pod_name, config.log_level)
metrics = ServiceMetrics(config.service_name, config.pod_name)

producer: Producer | None = None
_produce_lock = threading.Lock()


def _publish_sync(topic: str, key: str, value: bytes) -> dict[str, Any]:
    """Synchronously produce a message and wait for broker ack (acks=all)."""
    assert producer is not None
    result: dict[str, Any] = {}
    error_holder: list[KafkaError | None] = [None]

    def _on_delivery(err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            error_holder[0] = err
        else:
            result["topic"] = msg.topic()
            result["partition"] = msg.partition()
            result["offset"] = msg.offset()

    with _produce_lock:
        producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=value,
            on_delivery=_on_delivery,
        )
        remaining = producer.flush(timeout=15.0)

    if remaining > 0:
        metrics.inc("produce_errors_total")
        raise RuntimeError("Kafka producer flush timed out before delivery confirmation")

    if error_holder[0] is not None:
        metrics.inc("produce_errors_total")
        raise RuntimeError(f"Kafka delivery failed: {error_holder[0]}")

    metrics.inc("messages_produced_total")
    return result


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global producer
    producer = build_producer(config, client_id="financial-producer")
    metrics.set_ready(True)
    log_event(
        logger,
        logging.INFO,
        "Producer service started",
        bootstrap_servers=config.kafka_bootstrap_servers,
        topic=config.transactions_topic,
    )
    yield
    metrics.set_ready(False)
    if producer is not None:
        producer.flush(timeout=10.0)
    log_event(logger, logging.INFO, "Producer service stopped")


app = FastAPI(title="Financial Event Producer", version="1.0.0", lifespan=lifespan)


class BatchRequest(BaseModel):
    count: int = Field(default=20, ge=1, le=5000)
    num_accounts: int = Field(default=10, ge=1, le=500)
    account_prefix: str = Field(default="ACC")
    include_high_value: bool = Field(default=True)
    delay_ms: int = Field(default=0, ge=0, le=5000)


class OrderedSequenceRequest(BaseModel):
    accounts: list[str] = Field(default_factory=lambda: ["ACC-ORD-A", "ACC-ORD-B", "ACC-ORD-C"])
    events_per_account: int = Field(default=6, ge=2, le=100)


class InvalidEventRequest(BaseModel):
    account_id: str = Field(default="ACC-BAD-001")
    mode: str = Field(
        default="malformed_json",
        description="malformed_json | negative_amount | missing_account | bad_currency | transfer_no_target",
    )
    raw_payload: Optional[str] = None


class ReplayRequest(BaseModel):
    event: FinancialEvent
    times: int = Field(default=3, ge=1, le=20)


@app.get("/health")
def health() -> dict[str, Any]:
    return {"status": "ok", "service": config.service_name, "pod": config.pod_name}


@app.get("/ready")
def ready() -> dict[str, Any]:
    if not metrics.ready or producer is None:
        raise HTTPException(status_code=503, detail="Producer not ready")
    return {"status": "ready", "topic": config.transactions_topic}


@app.get("/stats")
def stats() -> dict[str, Any]:
    return metrics.snapshot()


@app.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics() -> str:
    return metrics.render_prometheus()


@app.post("/events")
def produce_event(event: FinancialEvent) -> dict[str, Any]:
    """Publish a single validated financial event keyed by account_id."""
    try:
        meta = _publish_sync(
            topic=config.transactions_topic,
            key=event.account_id,
            value=event.to_kafka_json(),
        )
    except Exception as exc:
        log_event(logger, logging.ERROR, "Failed to produce event", event_id=event.event_id, error=str(exc))
        raise HTTPException(status_code=502, detail=str(exc)) from exc

    log_event(
        logger,
        logging.INFO,
        "Produced financial event",
        event_id=event.event_id,
        account_id=event.account_id,
        event_type=event.event_type.value,
        amount=str(event.amount),
        partition=meta["partition"],
        offset=meta["offset"],
    )
    return {"acknowledged": True, "event_id": event.event_id, "account_id": event.account_id, **meta}


@app.post("/events/batch")
def produce_batch(req: BatchRequest) -> dict[str, Any]:
    """Generate and produce a batch of realistic banking events across multiple accounts."""
    produced: list[dict[str, Any]] = []
    partitions_hit: dict[int, int] = {}
    accounts = [f"{req.account_prefix}-{i:03d}" for i in range(1, req.num_accounts + 1)]

    for i in range(req.count):
        acc = accounts[i % len(accounts)]
        etype = random.choice([EventType.DEPOSIT, EventType.WITHDRAWAL, EventType.TRANSFER, EventType.STATUS_CHANGE])
        target_acc = None
        if etype == EventType.TRANSFER:
            others = [a for a in accounts if a != acc] or [f"{req.account_prefix}-EXT"]
            target_acc = random.choice(others)

        if req.include_high_value and i % 10 == 0 and etype != EventType.STATUS_CHANGE:
            amount = Decimal(str(round(random.uniform(11000.0, 25000.0), 2)))
        else:
            amount = Decimal(str(round(random.uniform(25.0, 950.0), 2)))

        status = TransactionStatus.COMPLETED
        if etype == EventType.STATUS_CHANGE:
            status = random.choice([TransactionStatus.PENDING, TransactionStatus.COMPLETED, TransactionStatus.FAILED])

        ev = FinancialEvent(
            account_id=acc,
            target_account_id=target_acc,
            event_type=etype,
            amount=amount,
            currency="USD",
            status=status,
            sequence_no=i + 1,
            metadata={"batch_index": i, "source": "batch-generator"},
        )
        meta = _publish_sync(config.transactions_topic, ev.account_id, ev.to_kafka_json())
        partitions_hit[meta["partition"]] = partitions_hit.get(meta["partition"], 0) + 1
        produced.append({"event_id": ev.event_id, "account_id": acc, "partition": meta["partition"], "offset": meta["offset"]})
        if req.delay_ms > 0:
            time.sleep(req.delay_ms / 1000.0)

    return {
        "acknowledged_count": len(produced),
        "partitions_distribution": {str(k): v for k, v in sorted(partitions_hit.items())},
        "sample_events": produced[:10],
        "event_ids": [p["event_id"] for p in produced],
    }


@app.post("/events/ordered-sequence")
def produce_ordered_sequence(req: OrderedSequenceRequest) -> dict[str, Any]:
    """Produce strictly ordered deposit -> withdrawal/transfer sequences per account."""
    summary: dict[str, dict[str, Any]] = {}
    for seq in range(1, req.events_per_account + 1):
        for acc in req.accounts:
            if seq == 1:
                etype = EventType.DEPOSIT
                amount = Decimal("1000.00")
                target = None
            elif seq % 2 == 0:
                etype = EventType.WITHDRAWAL
                amount = Decimal(f"{seq * 10}.00")
                target = None
            else:
                etype = EventType.DEPOSIT
                amount = Decimal(f"{seq * 25}.00")
                target = None

            ev = FinancialEvent(
                account_id=acc,
                target_account_id=target,
                event_type=etype,
                amount=amount,
                currency="USD",
                status=TransactionStatus.COMPLETED,
                sequence_no=seq,
                metadata={"experiment": "ordering"},
            )
            meta = _publish_sync(config.transactions_topic, ev.account_id, ev.to_kafka_json())
            entry = summary.setdefault(acc, {"partitions": set(), "offsets": [], "event_ids": []})
            entry["partitions"].add(meta["partition"])
            entry["offsets"].append(meta["offset"])
            entry["event_ids"].append(ev.event_id)

    return {
        "accounts": {
            acc: {
                "partitions": sorted(list(info["partitions"])),
                "offsets": info["offsets"],
                "event_count": len(info["event_ids"]),
            }
            for acc, info in summary.items()
        }
    }


@app.post("/events/replay")
def replay_event(req: ReplayRequest) -> dict[str, Any]:
    """Publish the exact same event_id multiple times to test consumer idempotency."""
    deliveries: list[dict[str, Any]] = []
    payload = req.event.to_kafka_json()
    for attempt in range(1, req.times + 1):
        meta = _publish_sync(config.transactions_topic, req.event.account_id, payload)
        deliveries.append({"attempt": attempt, **meta})
    return {
        "event_id": req.event.event_id,
        "account_id": req.event.account_id,
        "times_sent": req.times,
        "deliveries": deliveries,
    }


@app.post("/events/invalid")
def produce_invalid_event(req: InvalidEventRequest) -> dict[str, Any]:
    """Inject an intentionally invalid / poison-pill message into the transactions topic for DLQ testing."""
    if req.raw_payload is not None:
        raw = req.raw_payload.encode("utf-8")
    elif req.mode == "malformed_json":
        raw = b'{"event_id": "bad-json-001", "account_id": "ACC-BAD-001", "amount": NOT_A_NUMBER'
    elif req.mode == "negative_amount":
        raw = json.dumps(
            {
                "event_id": f"bad-neg-{uuid.uuid4().hex[:8]}",
                "transaction_id": "txn-bad-neg",
                "account_id": req.account_id,
                "event_type": "DEPOSIT",
                "amount": "-500.00",
                "currency": "USD",
                "status": "COMPLETED",
            }
        ).encode("utf-8")
    elif req.mode == "missing_account":
        raw = json.dumps(
            {
                "event_id": f"bad-noacc-{uuid.uuid4().hex[:8]}",
                "transaction_id": "txn-bad-noacc",
                "event_type": "DEPOSIT",
                "amount": "100.00",
                "currency": "USD",
            }
        ).encode("utf-8")
    elif req.mode == "bad_currency":
        raw = json.dumps(
            {
                "event_id": f"bad-curr-{uuid.uuid4().hex[:8]}",
                "transaction_id": "txn-bad-curr",
                "account_id": req.account_id,
                "event_type": "DEPOSIT",
                "amount": "100.00",
                "currency": "XYZ",
            }
        ).encode("utf-8")
    elif req.mode == "transfer_no_target":
        raw = json.dumps(
            {
                "event_id": f"bad-xfer-{uuid.uuid4().hex[:8]}",
                "transaction_id": "txn-bad-xfer",
                "account_id": req.account_id,
                "event_type": "TRANSFER",
                "amount": "250.00",
                "currency": "USD",
            }
        ).encode("utf-8")
    else:
        raise HTTPException(status_code=400, detail=f"Unknown invalid mode: {req.mode}")

    meta = _publish_sync(config.transactions_topic, req.account_id, raw)
    log_event(
        logger,
        logging.WARNING,
        "Injected invalid event for DLQ test",
        mode=req.mode,
        account_id=req.account_id,
        partition=meta["partition"],
        offset=meta["offset"],
    )
    return {"injected": True, "mode": req.mode, **meta}
