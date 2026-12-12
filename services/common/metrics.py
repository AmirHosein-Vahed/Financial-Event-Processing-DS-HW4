"""Thread-safe observability metrics and Prometheus exposition."""

from __future__ import annotations

import threading
import time
from typing import Any


class ServiceMetrics:
    def __init__(self, service_name: str, pod_name: str, group_id: str = ""):
        self.service_name = service_name
        self.pod_name = pod_name
        self.group_id = group_id
        self.started_at = time.time()
        self._lock = threading.Lock()
        self.counters: dict[str, int] = {
            "messages_received_total": 0,
            "messages_processed_total": 0,
            "messages_duplicate_skipped_total": 0,
            "messages_retried_total": 0,
            "messages_dlq_total": 0,
            "messages_produced_total": 0,
            "produce_errors_total": 0,
            "consumer_errors_total": 0,
            "rebalance_count_total": 0,
        }
        self.assigned_partitions: list[int] = []
        self.last_offsets: dict[int, int] = {}
        self.ready: bool = False
        self.alive: bool = True

    def inc(self, name: str, value: int = 1) -> None:
        with self._lock:
            self.counters[name] = self.counters.get(name, 0) + value

    def set_assigned_partitions(self, partitions: list[int]) -> None:
        with self._lock:
            self.assigned_partitions = sorted(partitions)
            self.counters["rebalance_count_total"] += 1

    def record_offset(self, partition: int, offset: int) -> None:
        with self._lock:
            self.last_offsets[partition] = offset

    def set_ready(self, ready: bool) -> None:
        with self._lock:
            self.ready = ready

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "service": self.service_name,
                "pod": self.pod_name,
                "consumer_group": self.group_id,
                "ready": self.ready,
                "uptime_seconds": round(time.time() - self.started_at, 2),
                "assigned_partitions": list(self.assigned_partitions),
                "last_offsets": {str(k): v for k, v in sorted(self.last_offsets.items())},
                "counters": dict(self.counters),
            }

    def render_prometheus(self) -> str:
        snap = self.snapshot()
        labels = f'service="{self.service_name}",pod="{self.pod_name}"'
        lines: list[str] = []
        for k, v in snap["counters"].items():
            lines.append(f"# TYPE {k} counter")
            lines.append(f"{k}{{{labels}}} {v}")
        lines.append("# TYPE assigned_partitions_count gauge")
        lines.append(f"assigned_partitions_count{{{labels}}} {len(snap['assigned_partitions'])}")
        for part, off in snap["last_offsets"].items():
            lines.append(f'consumer_last_offset{{{labels},partition="{part}"}} {off}')
        lines.append("# TYPE service_ready gauge")
        lines.append(f"service_ready{{{labels}}} {1 if snap['ready'] else 0}")
        return "\n".join(lines) + "\n"
