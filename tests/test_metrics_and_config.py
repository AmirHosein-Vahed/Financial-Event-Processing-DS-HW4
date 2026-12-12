"""Unit tests for observability metrics and configuration."""

import unittest

from services.common.config import load_config
from services.common.metrics import ServiceMetrics


class TestMetricsAndConfig(unittest.TestCase):
    def test_metrics_counters_and_prometheus_output(self) -> None:
        m = ServiceMetrics("analytics-consumer", "analytics-pod-0", "financial-analytics-group")
        m.set_ready(True)
        m.set_assigned_partitions([2, 0, 4])
        m.inc("messages_processed_total", 3)
        m.inc("messages_duplicate_skipped_total", 1)
        m.record_offset(0, 42)

        snap = m.snapshot()
        self.assertEqual(snap["assigned_partitions"], [0, 2, 4])
        self.assertEqual(snap["counters"]["messages_processed_total"], 3)
        self.assertEqual(snap["counters"]["messages_duplicate_skipped_total"], 1)
        self.assertEqual(snap["last_offsets"]["0"], 42)

        prom = m.render_prometheus()
        self.assertIn('messages_processed_total{service="analytics-consumer",pod="analytics-pod-0"} 3', prom)
        self.assertIn('consumer_last_offset{service="analytics-consumer",pod="analytics-pod-0",partition="0"} 42', prom)

    def test_default_config_loads(self) -> None:
        cfg = load_config("producer")
        self.assertEqual(cfg.service_name, "producer")
        self.assertEqual(cfg.transactions_topic, "financial.transactions")
        self.assertEqual(cfg.dlq_topic, "financial.transactions.dlq")


if __name__ == "__main__":
    unittest.main()
