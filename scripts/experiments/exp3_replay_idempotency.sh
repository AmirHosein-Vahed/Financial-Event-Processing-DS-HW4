#!/usr/bin/env bash
# =============================================================================
# Experiment 3: Repeated Event / Replay (Idempotency Verification)
# Publishes the exact same event_id 4 times (1 initial + 3 replays) and verifies
# in PostgreSQL that balance only increased ONCE and no duplicate rows exist.
# =============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../common_env.sh"

section "EXPERIMENT 3: Repeated Event / Replay (Idempotency)"

RUN_ID=$(date +%s)
EVENT_ID="exp3-idempotent-evt-${RUN_ID}"
ACCOUNT_ID="EXP3-ACC-${RUN_ID}"

PAYLOAD=$(cat <<EOF
{
  "event": {
    "event_id": "${EVENT_ID}",
    "transaction_id": "txn-exp3-${RUN_ID}",
    "account_id": "${ACCOUNT_ID}",
    "event_type": "DEPOSIT",
    "amount": "12500.00",
    "currency": "USD",
    "status": "COMPLETED",
    "sequence_no": 1,
    "metadata": {"experiment": "exp3-replay"}
  },
  "times": 4
}
EOF
)

echo "[1/3] Sending the SAME event_id=${EVENT_ID} (amount=\$12,500.00) 4 times to Kafka..."
producer_post "/events/replay" "${PAYLOAD}"

wait_for_zero_lag "financial-analytics-group" 30
wait_for_zero_lag "fraud-detection-group" 30
wait_for_zero_lag "transaction-statement-group" 30

echo "[2/3] Verifying PostgreSQL financial state (expected: net_balance=12500.00, event_count=1, 1 alert, 1 statement):"
psql_query "
SELECT account_id, total_deposits, net_balance, event_count, last_event_id
FROM account_analytics
WHERE account_id = '${ACCOUNT_ID}';
"

psql_query "
SELECT
  (SELECT COUNT(*) FROM analytics_processed_events WHERE event_id = '${EVENT_ID}') AS analytics_rows,
  (SELECT COUNT(*) FROM fraud_processed_events     WHERE event_id = '${EVENT_ID}') AS fraud_rows,
  (SELECT COUNT(*) FROM fraud_alerts               WHERE event_id = '${EVENT_ID}') AS fraud_alert_rows,
  (SELECT COUNT(*) FROM statement_entries          WHERE event_id = '${EVENT_ID}') AS statement_rows;
"

echo "[3/3] Checking analytics-consumer logs for 'Duplicate event skipped (idempotent)':"
kubectl -n "${NS}" logs -l app=analytics-consumer --tail=30 | grep "${EVENT_ID}" || true
echo "Experiment 3 completed."
