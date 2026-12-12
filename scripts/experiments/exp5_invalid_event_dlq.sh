#!/usr/bin/env bash
# =============================================================================
# Experiment 5: Invalid Event & Dead Letter Queue (DLQ) Isolation + Recovery
# Injects malformed JSON & business-invalid events, proves consumers do not
# crash or stall, inspects financial.transactions.dlq + dlq_audit_log, and
# demonstrates recovery by replaying a repaired event.
# =============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../common_env.sh"

section "EXPERIMENT 5: Invalid Event & DLQ Isolation + Recovery"

RUN_ID=$(date +%s)
ACC_BAD="EXP5-BAD-${RUN_ID}"
ACC_GOOD="EXP5-GOOD-${RUN_ID}"

echo "[1/5] Injecting two invalid events (malformed_json + negative_amount)..."
producer_post "/events/invalid" "{\"account_id\": \"${ACC_BAD}\", \"mode\": \"malformed_json\"}"
producer_post "/events/invalid" "{\"account_id\": \"${ACC_BAD}\", \"mode\": \"negative_amount\"}"

echo "[2/5] Sending a valid event immediately after to prove consumers are NOT blocked..."
producer_post "/events" "{
  \"event_id\": \"exp5-valid-${RUN_ID}\",
  \"transaction_id\": \"txn-exp5-valid-${RUN_ID}\",
  \"account_id\": \"${ACC_GOOD}\",
  \"event_type\": \"DEPOSIT\",
  \"amount\": \"750.00\",
  \"currency\": \"USD\",
  \"status\": \"COMPLETED\"
}"

wait_for_zero_lag "financial-analytics-group" 30
wait_for_zero_lag "fraud-detection-group" 30
wait_for_zero_lag "transaction-statement-group" 30

echo "[3/5] Verifying valid event processed normally in PostgreSQL while invalid ones were isolated:"
psql_query "
SELECT account_id, net_balance, event_count
FROM account_analytics
WHERE account_id IN ('${ACC_GOOD}', '${ACC_BAD}');
"

echo "[4/5] Inspecting DLQ audit rows in PostgreSQL and raw messages in Kafka topic 'financial.transactions.dlq':"
psql_query "
SELECT id, source_service, original_partition, original_offset, message_key, LEFT(reason, 90) AS reason
FROM dlq_audit_log
ORDER BY id DESC
LIMIT 6;
"

kubectl -n "${NS}" exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "${KAFKA_BOOTSTRAP}" \
  --topic financial.transactions.dlq \
  --from-beginning \
  --max-messages 3 \
  --property print.headers=true \
  --timeout-ms 10000 2>/dev/null || true

echo "[5/5] Demonstrating DLQ recovery: replaying a repaired event for ${ACC_BAD}..."
producer_post "/events" "{
  \"event_id\": \"exp5-recovered-${RUN_ID}\",
  \"transaction_id\": \"txn-exp5-rec-${RUN_ID}\",
  \"account_id\": \"${ACC_BAD}\",
  \"event_type\": \"DEPOSIT\",
  \"amount\": \"500.00\",
  \"currency\": \"USD\",
  \"status\": \"COMPLETED\",
  \"metadata\": {\"recovered_from_dlq\": true}
}"

wait_for_zero_lag "financial-analytics-group" 30

psql_query "
SELECT account_id, net_balance, event_count, last_event_id
FROM account_analytics
WHERE account_id = '${ACC_BAD}';
"
echo "Experiment 5 completed."
