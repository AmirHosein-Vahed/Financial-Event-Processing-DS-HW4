"""Centralized environment-based configuration for all services."""

import os
import socket
from dataclasses import dataclass


@dataclass(frozen=True)
class ServiceConfig:
    service_name: str
    pod_name: str
    kafka_bootstrap_servers: str
    transactions_topic: str
    dlq_topic: str
    consumer_group_id: str
    auto_offset_reset: str
    max_retries: int
    retry_backoff_ms: int
    db_host: str
    db_port: int
    db_name: str
    db_user: str
    db_password: str
    http_port: int
    log_level: str
    fraud_high_amount_threshold: float
    fraud_velocity_window_sec: int
    fraud_velocity_max_txns: int

    @property
    def db_dsn(self) -> str:
        return (
            f"host={self.db_host} port={self.db_port} dbname={self.db_name} "
            f"user={self.db_user} password={self.db_password}"
        )


def load_config(default_service_name: str, default_group_id: str = "") -> ServiceConfig:
    return ServiceConfig(
        service_name=os.getenv("SERVICE_NAME", default_service_name),
        pod_name=os.getenv("POD_NAME", socket.gethostname()),
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        transactions_topic=os.getenv("KAFKA_TRANSACTIONS_TOPIC", "financial.transactions"),
        dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", "financial.transactions.dlq"),
        consumer_group_id=os.getenv("KAFKA_CONSUMER_GROUP", default_group_id),
        auto_offset_reset=os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest"),
        max_retries=int(os.getenv("CONSUMER_MAX_RETRIES", "3")),
        retry_backoff_ms=int(os.getenv("CONSUMER_RETRY_BACKOFF_MS", "300")),
        db_host=os.getenv("POSTGRES_HOST", "postgres"),
        db_port=int(os.getenv("POSTGRES_PORT", "5432")),
        db_name=os.getenv("POSTGRES_DB", "financial_events"),
        db_user=os.getenv("POSTGRES_USER", "finuser"),
        db_password=os.getenv("POSTGRES_PASSWORD", "finpass123"),
        http_port=int(os.getenv("HTTP_PORT", "8000")),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        fraud_high_amount_threshold=float(os.getenv("FRAUD_HIGH_AMOUNT_THRESHOLD", "10000.0")),
        fraud_velocity_window_sec=int(os.getenv("FRAUD_VELOCITY_WINDOW_SEC", "60")),
        fraud_velocity_max_txns=int(os.getenv("FRAUD_VELOCITY_MAX_TXNS", "5")),
    )
