#!/usr/bin/env bash
# =============================================================================
# Experiment 7 (BONUS): Multi-Broker Kafka Replication & Broker Failure/Recovery
#   1. Shows 3-broker cluster with Replicas=[0,1,2] and ISR=[0,1,2]
#   2. Continuously produces events with acks=all, min.insync.replicas=2
#   3. Deletes broker pod kafka-1 mid-stream
#   4. Proves producer keeps receiving ACKs (2 ISR >= min.insync.replicas=2)
#   5. Waits for kafka-1 to restart and rejoin ISR=[0,1,2]
#   6. Verifies 100% of acknowledged events are present in PostgreSQL (zero loss)
# =============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../common_env.sh"

section "EXPERIMENT 7 (BONUS): 3-Broker Kafka Replication, Broker Failure & ISR Recovery"

RUN_ID=$(date +%s)
PREFIX="BONUS-BKR-${RUN_ID}"

echo "[1/6] Initial 3-broker topic partition leadership & ISR state:"
kafka_topics --describe --topic financial.transactions

echo "[2/6] Starting continuous event production (50 events, 250ms interval, acks=all)..."
producer_post "/events/batch" "{\"count\": 50, \"num_accounts\": 10, \"account_prefix\": \"${PREFIX}\", \"delay_ms\": 250}" > /tmp/exp7_produce.json &
PRODUCE_PID=$!

sleep 3
echo "[3/6] Stopping/deleting broker pod 'kafka-1' mid-stream!"
kubectl -n "${NS}" delete pod kafka-1 --grace-period=0 --force 2>/dev/null || kubectl -n "${NS}" delete pod kafka-1

sleep 4
echo "[4/6] Topic ISR state WHILE kafka-1 is down/restarting (expected: ISR shrinks to 2 brokers, cluster still serves writes):"
kafka_topics --describe --topic financial.transactions || true

echo "Waiting for continuous producer workload to finish..."
wait "${PRODUCE_PID}"
ACKED_COUNT=$(python3 -c "import json; d=json.load(open('/tmp/exp7_produce.json')); print(d['acknowledged_count'])")
echo "Producer completed! Total acknowledged events (acks=all): ${ACKED_COUNT}"

echo "[5/6] Waiting for kafka-1 StatefulSet pod to become Ready and rejoin ISR..."
kubectl -n "${NS}" rollout status statefulset/kafka --timeout=180s
sleep 8
echo "Topic ISR state AFTER kafka-1 recovery (expected: Isr: 0,1,2 across all 6 partitions):"
kafka_topics --describe --topic financial.transactions

echo "[6/6] Waiting for all consumer groups to catch up and verifying ZERO lost events in PostgreSQL..."
wait_for_zero_lag "financial-analytics-group" 60
wait_for_zero_lag "fraud-detection-group" 60
wait_for_zero_lag "transaction-statement-group" 60

psql_query "
SELECT
  ${ACKED_COUNT} AS producer_acknowledged_events,
  (SELECT COUNT(*) FROM analytics_processed_events WHERE account_id LIKE '${PREFIX}-%') AS analytics_persisted,
  (SELECT COUNT(*) FROM fraud_processed_events     WHERE account_id LIKE '${PREFIX}-%') AS fraud_persisted,
  (SELECT COUNT(*) FROM statement_entries          WHERE account_id LIKE '${PREFIX}-%') AS statement_persisted;
"
rm -f /tmp/exp7_produce.json
echo "Experiment 7 (Bonus) completed."
