"""PostgreSQL connection helper with startup retry and DLQ audit logging."""

from __future__ import annotations

import logging
import time
from contextlib import contextmanager
from typing import Iterator

import psycopg2
import psycopg2.pool

from services.common.config import ServiceConfig
from services.common.logging_utils import log_event


class DatabasePool:
    def __init__(self, config: ServiceConfig, logger: logging.Logger, minconn: int = 1, maxconn: int = 8):
        self.config = config
        self.logger = logger
        self._pool: psycopg2.pool.ThreadedConnectionPool | None = None
        self._minconn = minconn
        self._maxconn = maxconn

    def connect_with_retry(self, max_attempts: int = 30, delay_sec: float = 2.0) -> None:
        last_err: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            try:
                self._pool = psycopg2.pool.ThreadedConnectionPool(
                    self._minconn, self._maxconn, dsn=self.config.db_dsn
                )
                with self.connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute("SELECT 1")
                log_event(self.logger, logging.INFO, "Connected to PostgreSQL", attempt=attempt)
                return
            except Exception as exc:
                last_err = exc
                log_event(
                    self.logger,
                    logging.WARNING,
                    "Waiting for PostgreSQL...",
                    attempt=attempt,
                    error=str(exc),
                )
                time.sleep(delay_sec)
        raise RuntimeError(f"Could not connect to PostgreSQL after {max_attempts} attempts: {last_err}")

    @contextmanager
    def connection(self) -> Iterator[psycopg2.extensions.connection]:
        if self._pool is None:
            raise RuntimeError("DatabasePool is not initialized")
        conn = self._pool.getconn()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            self._pool.putconn(conn)

    def health_check(self) -> bool:
        try:
            with self.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
            return True
        except Exception:
            return False

    def record_dlq_audit(
        self,
        source_service: str,
        original_topic: str,
        original_partition: int,
        original_offset: int,
        message_key: str | None,
        reason: str,
        raw_payload: str,
        pod_name: str,
    ) -> None:
        try:
            with self.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO dlq_audit_log (
                            source_service, original_topic, original_partition,
                            original_offset, message_key, reason, raw_payload, pod_name
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        (
                            source_service,
                            original_topic,
                            original_partition,
                            original_offset,
                            message_key,
                            reason[:2000],
                            raw_payload[:4000],
                            pod_name,
                        ),
                    )
        except Exception as exc:
            log_event(self.logger, logging.ERROR, "Failed to write dlq_audit_log", error=str(exc))

    def close(self) -> None:
        if self._pool is not None:
            self._pool.closeall()
            self._pool = None
