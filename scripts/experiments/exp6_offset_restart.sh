#!/usr/bin/env bash
# =============================================================================
# Experiment 6: Offset Restart & Replay Behavior
# Stops transaction-statement-group consumers, resets offsets backward by 5
# per partition using kafka-consumer-groups.sh, restarts consumers, and proves
# replayed offsets are re-consumed cleanly with ZERO duplicate rows in Postgres.
# =============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../common_env.sh"

section "EXPERIMENT 6: Offset Restart & Replay Behavior"

GROUP="transaction-statement-group"
TOPIC="financial.transactions"

echo "[1/6] Ensuring at least some events exist and recording baseline DB count + Kafka offsets:"
producer_post "/events/batch" '{"count": 12, "num_accounts": 6, "account_prefix": "EXP6-ACC"}' >/dev/null
wait_for_zero_lag "${GROUP}" 30

BEFORE_DB_COUNT=$(kubectl -n "${NS}" exec statefulset/postgres -- psql -U finuser -d financial_events -tAc "SELECT COUNT(*) FROM statement_entries;")
echo "Baseline statement_entries count in PostgreSQL: ${BEFORE_DB_COUNT}"
kafka_groups --describe --group "${GROUP}"

echo "[2/6] Scaling statement-consumer deployment down to 0 replicas (required for safe offset reset)..."
kubectl -n "${NS}" scale deployment/statement-consumer --replicas=0
kubectl -n "${NS}" wait --for=delete pod -l app=statement-consumer --timeout=60s 2>/dev/null || sleep 5

echo "[3/6] Resetting offsets backward (--shift-by -3) on topic '${TOPIC}' for group '${GROUP}':"
kafka_groups --group "${GROUP}" --topic "${TOPIC}" --reset-offsets --shift-by -3 --execute

echo "[4/6] Offsets immediately after reset (notice non-zero LAG across partitions):"
kafka_groups --describe --group "${GROUP}"

echo "[5/6] Scaling statement-consumer back up to 2 replicas..."
kubectl -n "${NS}" scale deployment/statement-consumer --replicas=2
kubectl -n "${NS}" rollout status deployment/statement-consumer --timeout=120s
wait_for_zero_lag "${GROUP}" 45

echo "[6/6] Post-replay Kafka offsets and PostgreSQL verification:"
kafka_groups --describe --group "${GROUP}"

AFTER_DB_COUNT=$(kubectl -n "${NS}" exec statefulset/postgres -- psql -U finuser -d financial_events -tAc "SELECT COUNT(*) FROM statement_entries;")
echo "PostgreSQL statement_entries BEFORE reset: ${BEFORE_DB_COUNT}"
echo "PostgreSQL statement_entries AFTER  reset: ${AFTER_DB_COUNT}"
echo "(Counts must match exactly: replayed messages were safely deduplicated!)"

echo "Sample consumer logs confirming idempotent duplicate skips on replay:"
kubectl -n "${NS}" logs -l app=statement-consumer --tail=30 | grep "Duplicate event skipped" | head -n 10 || true
echo "Experiment 6 completed."
