"""Kafka producer, consumer, retry-with-backoff, and DLQ routing utilities."""

from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime, timezone
from typing import Callable

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition

from services.common.config import ServiceConfig
from services.common.db import DatabasePool
from services.common.logging_utils import log_event
from services.common.metrics import ServiceMetrics
from services.common.models import EventValidationError, FinancialEvent, parse_financial_event


def build_producer(config: ServiceConfig, client_id: str) -> Producer:
    """Create a durable, idempotent Kafka Producer (acks=all, enable.idempotence=true)."""
    return Producer(
        {
            "bootstrap.servers": config.kafka_bootstrap_servers,
            "client.id": f"{client_id}-{config.pod_name}",
            "acks": "all",
            "enable.idempotence": True,
            "retries": 10,
            "retry.backoff.ms": 300,
            "delivery.timeout.ms": 30000,
            "request.timeout.ms": 10000,
            "max.in.flight.requests.per.connection": 5,
            "compression.type": "snappy",
        }
    )


def build_consumer(config: ServiceConfig) -> Consumer:
    """Create a Kafka Consumer with manual offset commits (enable.auto.commit=False)."""
    return Consumer(
        {
            "bootstrap.servers": config.kafka_bootstrap_servers,
            "group.id": config.consumer_group_id,
            "client.id": f"{config.service_name}-{config.pod_name}",
            "auto.offset.reset": config.auto_offset_reset,
            "enable.auto.commit": False,
            "session.timeout.ms": 15000,
            "heartbeat.interval.ms": 5000,
            "max.poll.interval.ms": 300000,
            "partition.assignment.strategy": "cooperative-sticky",
        }
    )


class ReliableConsumerRunner:
    """
    Reusable Kafka consumer loop implementing:
      1. Cooperative rebalancing callbacks with partition visibility
      2. Strict event validation (poison pills routed immediately to DLQ)
      3. Exponential backoff retries for transient processing/DB errors
      4. Dead Letter Queue (DLQ) publication with diagnostic headers
      5. Manual synchronous offset commits ONLY after DB commit or DLQ handoff
    """

    def __init__(
        self,
        config: ServiceConfig,
        db: DatabasePool,
        metrics: ServiceMetrics,
        logger: logging.Logger,
        handler: Callable[[FinancialEvent, int, int], bool],
    ):
        self.config = config
        self.db = db
        self.metrics = metrics
        self.logger = logger
        self.handler = handler
        self._stop_event = threading.Event()
        self._consumer: Consumer | None = None
        self._dlq_producer: Producer | None = None

    def stop(self) -> None:
        self._stop_event.set()

    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        part_ids = [tp.partition for tp in partitions]
        self.metrics.set_assigned_partitions(part_ids)
        log_event(
            self.logger,
            logging.INFO,
            "Partitions assigned",
            group=self.config.consumer_group_id,
            partitions=part_ids,
        )

    def _on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        part_ids = [tp.partition for tp in partitions]
        log_event(
            self.logger,
            logging.WARNING,
            "Partitions revoked (rebalance)",
            group=self.config.consumer_group_id,
            revoked_partitions=part_ids,
        )

    def _send_to_dlq(self, msg: Message, reason: str, error_type: str) -> None:
        assert self._dlq_producer is not None
        raw_bytes = msg.value() if msg.value() is not None else b""
        raw_key = msg.key()
        key_str = raw_key.decode("utf-8", errors="replace") if raw_key else None
        raw_str = raw_bytes.decode("utf-8", errors="replace")

        headers = [
            ("x-dlq-source-service", self.config.service_name.encode("utf-8")),
            ("x-dlq-consumer-group", self.config.consumer_group_id.encode("utf-8")),
            ("x-dlq-pod", self.config.pod_name.encode("utf-8")),
            ("x-dlq-error-type", error_type.encode("utf-8")),
            ("x-dlq-reason", reason[:500].encode("utf-8")),
            ("x-dlq-original-topic", (msg.topic() or "").encode("utf-8")),
            ("x-dlq-original-partition", str(msg.partition()).encode("utf-8")),
            ("x-dlq-original-offset", str(msg.offset()).encode("utf-8")),
            ("x-dlq-failed-at", datetime.now(timezone.utc).isoformat().encode("utf-8")),
        ]

        envelope = json.dumps(
            {
                "source_service": self.config.service_name,
                "consumer_group": self.config.consumer_group_id,
                "original_topic": msg.topic(),
                "original_partition": msg.partition(),
                "original_offset": msg.offset(),
                "message_key": key_str,
                "error_type": error_type,
                "reason": reason,
                "failed_at": datetime.now(timezone.utc).isoformat(),
                "raw_payload": raw_str,
            }
        ).encode("utf-8")

        delivery_err: list[KafkaError | None] = [None]

        def _on_delivery(err: KafkaError | None, _m: Message) -> None:
            delivery_err[0] = err

        self._dlq_producer.produce(
            topic=self.config.dlq_topic,
            key=raw_key,
            value=envelope,
            headers=headers,
            on_delivery=_on_delivery,
        )
        self._dlq_producer.flush(timeout=10.0)
        if delivery_err[0] is not None:
            raise KafkaException(delivery_err[0])

        self.metrics.inc("messages_dlq_total")
        self.db.record_dlq_audit(
            source_service=self.config.service_name,
            original_topic=msg.topic() or self.config.transactions_topic,
            original_partition=msg.partition(),
            original_offset=msg.offset(),
            message_key=key_str,
            reason=f"[{error_type}] {reason}",
            raw_payload=raw_str,
            pod_name=self.config.pod_name,
        )
        log_event(
            self.logger,
            logging.WARNING,
            "Routed message to DLQ",
            dlq_topic=self.config.dlq_topic,
            partition=msg.partition(),
            offset=msg.offset(),
            error_type=error_type,
            reason=reason,
        )

    def _process_message(self, msg: Message) -> None:
        self.metrics.inc("messages_received_total")
        partition = msg.partition()
        offset = msg.offset()

        # Step 1: Parse & validate (non-retryable poison pills go directly to DLQ)
        try:
            event = parse_financial_event(msg.value())
        except EventValidationError as exc:
            self._send_to_dlq(msg, str(exc), error_type="VALIDATION_ERROR")
            return

        # Optional test hook: allow simulating a transient or permanent processing error
        if event.metadata.get("simulate_permanent_error") is True:
            self._send_to_dlq(
                msg,
                "Simulated permanent processing error requested in metadata",
                error_type="PROCESSING_ERROR",
            )
            return

        # Step 2: Process with exponential backoff retries for transient failures
        last_exc: Exception | None = None
        for attempt in range(1, self.config.max_retries + 1):
            try:
                inserted = self.handler(event, partition, offset)
                if inserted:
                    self.metrics.inc("messages_processed_total")
                    log_event(
                        self.logger,
                        logging.INFO,
                        "Processed financial event",
                        event_id=event.event_id,
                        transaction_id=event.transaction_id,
                        account_id=event.account_id,
                        event_type=event.event_type.value,
                        amount=str(event.amount),
                        partition=partition,
                        offset=offset,
                    )
                else:
                    self.metrics.inc("messages_duplicate_skipped_total")
                    log_event(
                        self.logger,
                        logging.INFO,
                        "Duplicate event skipped (idempotent)",
                        event_id=event.event_id,
                        account_id=event.account_id,
                        partition=partition,
                        offset=offset,
                    )
                return
            except Exception as exc:
                last_exc = exc
                self.metrics.inc("consumer_errors_total")
                if attempt < self.config.max_retries:
                    self.metrics.inc("messages_retried_total")
                    backoff_sec = (self.config.retry_backoff_ms / 1000.0) * (2 ** (attempt - 1))
                    log_event(
                        self.logger,
                        logging.WARNING,
                        "Transient processing error, retrying",
                        event_id=event.event_id,
                        attempt=attempt,
                        max_retries=self.config.max_retries,
                        backoff_sec=backoff_sec,
                        error=str(exc),
                    )
                    time.sleep(backoff_sec)

        # Step 3: Retries exhausted -> isolate in DLQ so consumer never enters an infinite loop
        self._send_to_dlq(
            msg,
            f"Exhausted {self.config.max_retries} retries: {last_exc}",
            error_type="RETRIES_EXHAUSTED",
        )

    def run_forever(self) -> None:
        self._dlq_producer = build_producer(self.config, client_id=f"{self.config.service_name}-dlq")
        self._consumer = build_consumer(self.config)
        self._consumer.subscribe(
            [self.config.transactions_topic],
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
        )
        self.metrics.set_ready(True)
        log_event(
            self.logger,
            logging.INFO,
            "Kafka consumer started",
            topic=self.config.transactions_topic,
            group=self.config.consumer_group_id,
            bootstrap_servers=self.config.kafka_bootstrap_servers,
        )

        try:
            while not self._stop_event.is_set():
                msg = self._consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    self.metrics.inc("consumer_errors_total")
                    log_event(
                        self.logger,
                        logging.ERROR,
                        "Kafka poll error",
                        error=str(msg.error()),
                    )
                    continue

                self._process_message(msg)
                # Manual synchronous commit AFTER durable DB commit or DLQ handoff
                self._consumer.commit(message=msg, asynchronous=False)
                self.metrics.record_offset(msg.partition(), msg.offset())
        finally:
            self.metrics.set_ready(False)
            if self._consumer is not None:
                self._consumer.close()
            if self._dlq_producer is not None:
                self._dlq_producer.flush(timeout=5.0)
            log_event(self.logger, logging.INFO, "Kafka consumer stopped cleanly")
