#!/usr/bin/env bash
# =============================================================================
# Experiment 2: Consumer Pod Failure & Rebalancing
# Deletes one analytics-consumer pod mid-stream, observes Kafka partition
# rebalancing onto surviving pods + Kubernetes pod replacement, and verifies
# zero lost events in PostgreSQL.
# =============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../common_env.sh"

section "EXPERIMENT 2: Consumer Pod Failure & Rebalancing"

echo "[1/5] Baseline partition assignment for financial-analytics-group:"
kafka_groups --describe --group financial-analytics-group

VICTIM_POD=$(kubectl -n "${NS}" get pods -l app=analytics-consumer -o jsonpath='{.items[0].metadata.name}')
echo "[2/5] Selected victim pod: ${VICTIM_POD}"

echo "[3/5] Starting event batch (40 events, 150ms spacing) in background..."
producer_post "/events/batch" '{"count": 40, "num_accounts": 12, "account_prefix": "EXP2-ACC", "delay_ms": 150}' > /tmp/exp2_produce.json &
PRODUCE_PID=$!

sleep 2
echo "[4/5] Deleting consumer pod ${VICTIM_POD} mid-processing..."
kubectl -n "${NS}" delete pod "${VICTIM_POD}" --grace-period=0 --force 2>/dev/null || kubectl -n "${NS}" delete pod "${VICTIM_POD}"

wait "${PRODUCE_PID}"
echo "Producer batch completed:"
cat /tmp/exp2_produce.json | head -c 400; echo ""

echo "Waiting for Deployment recovery and rebalance..."
kubectl -n "${NS}" rollout status deployment/analytics-consumer --timeout=120s
wait_for_zero_lag "financial-analytics-group" 45

echo "[5/5] Post-failure Kafka consumer group state:"
kafka_groups --describe --group financial-analytics-group

echo "Verifying all 40 events were processed in PostgreSQL (zero loss):"
psql_query "
SELECT processed_by_pod, COUNT(*) AS events_processed
FROM analytics_processed_events
WHERE account_id LIKE 'EXP2-ACC-%'
GROUP BY processed_by_pod
ORDER BY processed_by_pod;
"
psql_query "
SELECT COUNT(*) AS total_exp2_events_in_db
FROM analytics_processed_events
WHERE account_id LIKE 'EXP2-ACC-%';
"
rm -f /tmp/exp2_produce.json
echo "Experiment 2 completed."
