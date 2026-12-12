#!/usr/bin/env bash
# =============================================================================
# Experiment 4: Partition Key & Per-Account Ordering
# Sends ordered sequences (sequence_no 1..8) for 3 accounts and verifies in
# PostgreSQL that each account landed on a SINGLE partition and was consumed
# in strictly monotonic (sequence_no, kafka_offset, running_balance) order.
# =============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../common_env.sh"

section "EXPERIMENT 4: Partition Key & Per-Account Ordering"

RUN_ID=$(date +%s)
ACC_A="EXP4-A-${RUN_ID}"
ACC_B="EXP4-B-${RUN_ID}"
ACC_C="EXP4-C-${RUN_ID}"

echo "[1/3] Producing 8 ordered events per account for ${ACC_A}, ${ACC_B}, ${ACC_C}..."
producer_post "/events/ordered-sequence" "{\"accounts\": [\"${ACC_A}\", \"${ACC_B}\", \"${ACC_C}\"], \"events_per_account\": 8}"

wait_for_zero_lag "transaction-statement-group" 30
wait_for_zero_lag "financial-analytics-group" 30

echo "[2/3] Verifying single-partition affinity per account_id (distinct_partitions MUST be 1):"
psql_query "
SELECT account_id,
       COUNT(*) AS total_events,
       COUNT(DISTINCT kafka_partition) AS distinct_partitions,
       MIN(kafka_partition) AS assigned_partition,
       MIN(kafka_offset) AS first_offset,
       MAX(kafka_offset) AS last_offset
FROM statement_entries
WHERE account_id IN ('${ACC_A}', '${ACC_B}', '${ACC_C}')
GROUP BY account_id
ORDER BY account_id;
"

echo "[3/3] Verifying strictly monotonic sequence_no & running_balance for ${ACC_A}:"
psql_query "
SELECT id, account_id, sequence_no, event_type, amount, signed_delta, running_balance, kafka_partition, kafka_offset
FROM statement_entries
WHERE account_id = '${ACC_A}'
ORDER BY id ASC;
"
echo "Experiment 4 completed."
