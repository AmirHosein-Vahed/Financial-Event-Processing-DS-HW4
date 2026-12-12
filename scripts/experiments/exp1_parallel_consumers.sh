#!/usr/bin/env bash
# =============================================================================
# Experiment 1: Parallel Consumer Processing
# Shows partition assignment across 3 replicas of financial-analytics-group and
# proves via Kafka Consumer Group state + PostgreSQL rows that multiple pods
# consumed different partitions in parallel.
# =============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../common_env.sh"

section "EXPERIMENT 1: Parallel Consumer Processing (3 Replicas, 6 Partitions)"

echo "[1/4] Ensuring analytics-consumer has 3 ready replicas..."
kubectl -n "${NS}" scale deployment/analytics-consumer --replicas=3
kubectl -n "${NS}" rollout status deployment/analytics-consumer --timeout=120s
sleep 5

echo "[2/4] Describing Kafka Consumer Group 'financial-analytics-group' (partition assignment):"
kafka_groups --describe --group financial-analytics-group

echo "[3/4] Producing 36 financial events across 12 accounts (keyed by account_id)..."
producer_post "/events/batch" '{"count": 36, "num_accounts": 12, "account_prefix": "EXP1-ACC", "include_high_value": true}'

wait_for_zero_lag "financial-analytics-group" 30
wait_for_zero_lag "fraud-detection-group" 30
wait_for_zero_lag "transaction-statement-group" 30

echo "[4/4] Verifying parallel consumption in PostgreSQL (events per pod & partition):"
psql_query "
SELECT processed_by_pod,
       COUNT(*) AS events_processed,
       STRING_AGG(DISTINCT kafka_partition::text, ',' ORDER BY kafka_partition::text) AS partitions_handled
FROM analytics_processed_events
WHERE account_id LIKE 'EXP1-ACC-%'
GROUP BY processed_by_pod
ORDER BY processed_by_pod;
"

echo "Checking independent processing across all 3 consumer groups:"
psql_query "
SELECT
  (SELECT COUNT(*) FROM analytics_processed_events WHERE account_id LIKE 'EXP1-ACC-%') AS analytics_rows,
  (SELECT COUNT(*) FROM fraud_processed_events     WHERE account_id LIKE 'EXP1-ACC-%') AS fraud_rows,
  (SELECT COUNT(*) FROM statement_entries          WHERE account_id LIKE 'EXP1-ACC-%') AS statement_rows;
"
echo "Experiment 1 completed."
