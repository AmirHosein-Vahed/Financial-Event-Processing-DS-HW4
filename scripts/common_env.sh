#!/usr/bin/env bash
# Shared helper functions for Assignment 4 Kubernetes (Minikube) experiments.
set -euo pipefail

export NS="${NS:-financial-events}"
export KAFKA_BOOTSTRAP="kafka-0.kafka-headless.${NS}.svc.cluster.local:9092,kafka-1.kafka-headless.${NS}.svc.cluster.local:9092,kafka-2.kafka-headless.${NS}.svc.cluster.local:9092"

section() {
  echo ""
  echo "================================================================================"
  echo "  $1"
  echo "================================================================================"
}

# Execute an HTTP POST with JSON payload against the in-cluster Producer service
producer_post() {
  local path="$1"
  local payload="$2"
  kubectl -n "${NS}" exec deploy/producer -- python3 -c "
import urllib.request, sys
req = urllib.request.Request(
    'http://127.0.0.1:8000${path}',
    data=sys.argv[1].encode('utf-8'),
    headers={'Content-Type': 'application/json'},
    method='POST'
)
with urllib.request.urlopen(req, timeout=30) as resp:
    print(resp.read().decode('utf-8'))
" "${payload}"
}

# Execute an HTTP GET against the in-cluster Producer service
producer_get() {
  local path="$1"
  kubectl -n "${NS}" exec deploy/producer -- python3 -c "
import urllib.request
with urllib.request.urlopen('http://127.0.0.1:8000${path}', timeout=15) as resp:
    print(resp.read().decode('utf-8'))
"
}

# Run a SQL query on PostgreSQL StatefulSet
psql_query() {
  local sql="$1"
  kubectl -n "${NS}" exec statefulset/postgres -- psql -U finuser -d financial_events -c "${sql}"
}

# Run Kafka CLI commands on kafka-0 (stays alive during kafka-1 failure test)
kafka_topics() {
  kubectl -n "${NS}" exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${KAFKA_BOOTSTRAP}" "$@"
}

kafka_groups() {
  kubectl -n "${NS}" exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "${KAFKA_BOOTSTRAP}" "$@"
}

wait_for_zero_lag() {
  local group="$1"
  local max_wait="${2:-45}"
  echo "Waiting for consumer group '${group}' to catch up (max ${max_wait}s)..."
  for _ in $(seq 1 "${max_wait}"); do
    local total_lag
    total_lag=$(kafka_groups --describe --group "${group}" 2>/dev/null \
      | awk 'NR>1 && $6 ~ /^[0-9]+$/ {sum += $6} END {print sum+0}')
    if [[ "${total_lag}" == "0" ]]; then
      echo "Consumer group '${group}' lag is 0."
      return 0
    fi
    sleep 1
  done
  echo "WARNING: Consumer group '${group}' still has non-zero lag after ${max_wait}s."
}
