# Technical Report: Real-Time Financial Event Processing with Apache Kafka on Kubernetes

**Course:** Distributed Systems — Assignment 4 (Iran University of Science and Technology)  
**Platform:** Apache Kafka 3.8.1 (KRaft 3-Broker Cluster), PostgreSQL 16, Python 3.11 (FastAPI + `confluent-kafka`), Kubernetes (Minikube)

---

## 1. System Architecture

The platform implements an event-driven financial stream-processing pipeline deployed in the `financial-events` Kubernetes namespace on Minikube:

1. **Event Ingestion (`producer` Deployment):** A FastAPI HTTP service accepts banking transaction events (`DEPOSIT`, `WITHDRAWAL`, `TRANSFER`, `STATUS_CHANGE`), validates them against a canonical Pydantic schema, and publishes them synchronously to Apache Kafka using `account_id` as the message key.
2. **Event Backbone (`kafka` 3-Broker StatefulSet):** Three Apache Kafka brokers running in **KRaft mode** (combined `broker,controller` quorum, eliminating ZooKeeper) with PersistentVolumeClaims (`volumeClaimTemplates`), a Headless Service (`kafka-headless`) for stable per-broker DNS, a ClusterIP Service (`kafka:9092`) for client bootstrap, and a `PodDisruptionBudget` (`minAvailable: 2`).
3. **Independent Consumer Services (3 Consumer Groups):**
   - **Financial Analytics (`financial-analytics-group`, 3 replicas):** Aggregates deposits, withdrawals, transfers, and net balances per account in PostgreSQL.
   - **Fraud Detection (`fraud-detection-group`, 2 replicas):** Evaluates real-time risk rules (high-value thresholds, short-window velocity, failed status anomalies, high-risk jurisdictions) and persists alerts.
   - **Transaction Statement (`transaction-statement-group`, 2 replicas):** Maintains a strictly ordered, per-account running-balance statement ledger.
4. **Authoritative Sink (`postgres` StatefulSet):** PostgreSQL 16 with PVC persistence storing per-service processed event logs, aggregates, fraud alerts, statements, and DLQ audit records.

---

## 2. Canonical Event Schema

Every event serialized to `financial.transactions` conforms to the JSON schema enforced by `services/common/models.py`:

| Field | Type | Constraints / Semantics |
| :--- | :--- | :--- |
| `event_id` | UUID / String | Globally unique idempotency key (enforced `UNIQUE` in every consumer DB table) |
| `transaction_id` | String | Business transaction identifier |
| `account_id` | String | **Kafka message key** — guarantees partition affinity and per-account ordering |
| `target_account_id` | String (optional) | Required for `TRANSFER`; must differ from `account_id` |
| `event_type` | Enum | `DEPOSIT`, `WITHDRAWAL`, `TRANSFER`, `STATUS_CHANGE` |
| `amount` | Decimal(18,2) | Strictly `> 0` for financial movements; `>= 0` for `STATUS_CHANGE` |
| `currency` | ISO Code | Whitelisted currencies (`USD`, `EUR`, `GBP`, `IRR`, `JPY`, `CAD`, `AUD`) |
| `status` | Enum | `PENDING`, `COMPLETED`, `FAILED`, `REVERSED` (only `COMPLETED` mutates balances) |
| `sequence_no` | Integer (optional) | Monotonic per-account sequence number for ordering verification |
| `timestamp` | ISO-8601 UTC | Event creation timestamp |
| `metadata` | JSON Object | Extensible attributes (e.g., `country`, `source`, `recovered_from_dlq`) |

---

## 3. Topic, Partition & Message Key Design

- **`financial.transactions`:** Configured with **6 partitions**, **replication factor 3**, and `min.insync.replicas=2`. Six partitions allow clean even distribution across 1, 2, 3, or 6 consumer replicas (for example, 3 `analytics-consumer` pods each receive 2 partitions).
- **`financial.transactions.dlq`:** Configured with **3 partitions**, **replication factor 3**, and `min.insync.replicas=2`.
- **Partition Key (`account_id`):** Kafka's default murmur2 hash partitioner maps all events sharing the same `account_id` to the exact same partition. Because Kafka guarantees strict FIFO ordering within a single partition, all deposits, withdrawals, and transfers for an account are consumed in exact production order.

---

## 4. Producer Durability, Consumer Groups & Offset Strategy

- **Producer Durability:** Configured with `acks=all`, `enable.idempotence=True`, `retries=10`, and `max.in.flight.requests.per.connection=5`. Combined with `replication-factor=3` and `min.insync.replicas=2`, an event is only acknowledged after being durably replicated to at least two in-sync brokers, preventing silent data loss during single-broker failure.
- **Independent Consumer Groups:** `financial-analytics-group`, `fraud-detection-group`, and `transaction-statement-group` maintain independent committed offsets in `__consumer_offsets`, allowing each service to process the full stream at its own pace and replay independently.
- **Offset Management:** `enable.auto.commit=False` with **manual synchronous commits** (`consumer.commit(message=msg, asynchronous=False)`) executed only *after* the PostgreSQL transaction commits or the message is durably written to the DLQ. Rebalancing uses `cooperative-sticky` assignment to minimize stop-the-world pauses.

---

## 5. Idempotency & Duplicate Handling

Because manual commits after DB writes provide **at-least-once** delivery (a crash between DB commit and Kafka offset commit will redeliver the message), every consumer enforces **idempotent sinks**:

- Each consumer table defines `event_id` as `PRIMARY KEY` or `UNIQUE`.
- Consumers execute `INSERT ... ON CONFLICT (event_id) DO NOTHING RETURNING ...` inside the **same PostgreSQL transaction** as balance updates, alert insertions, or statement appends.
- If `RETURNING` yields no row, the transaction skips all financial mutations, increments `messages_duplicate_skipped_total`, logs `"Duplicate event skipped (idempotent)"`, and commits the offset.
- For `statement-consumer`, `pg_advisory_xact_lock(hashtext(account_id))` serializes per-account running-balance calculation inside the transaction.

---

## 6. Retry Policy & Dead Letter Queue (DLQ) Design

`services/common/kafka_utils.py` (`ReliableConsumerRunner`) separates error classes to avoid infinite retry loops:

1. **Validation / Poison-Pill Errors (`EventValidationError`):** Malformed JSON, negative amounts, unsupported currencies, or missing `target_account_id` on transfers are non-retryable and routed immediately to `financial.transactions.dlq`.
2. **Transient Processing / DB Errors:** Retried up to `CONSUMER_MAX_RETRIES` (default `3`) with exponential backoff (`300ms`, `600ms`, `1200ms`). If retries are exhausted, the message is routed to `financial.transactions.dlq`.
3. **DLQ Envelope & Recovery:** Every DLQ record includes diagnostic Kafka headers (`x-dlq-source-service`, `x-dlq-error-type`, `x-dlq-reason`, `x-dlq-original-topic`, `x-dlq-original-partition`, `x-dlq-original-offset`, `x-dlq-failed-at`) and is also mirrored to `dlq_audit_log` in PostgreSQL. Operators inspect and recover events using `scripts/dlq_tool.py`.

---

## 7. Kubernetes Deployment & Observability

All Kubernetes resources live in `k8s/`:
- **Configuration & Secrets:** `01-configmap.yaml` (Kafka bootstrap, topics, retry settings, fraud thresholds) and `02-secrets.yaml` (PostgreSQL credentials).
- **Stateful Workloads:** `03-postgres.yaml` and `04-kafka.yaml` use StatefulSets with `volumeClaimTemplates` (`2Gi` PVCs) and `initContainers` to guarantee clean PVC directory ownership on Minikube.
- **Topic Provisioning:** `05-kafka-init-job.yaml` runs a one-shot Kubernetes Job to idempotently create both replicated topics.
- **Observability:** All services emit structured JSON logs (containing `service`, `pod`, `event_id`, `account_id`, `partition`, `offset`) and expose `/health`, `/ready`, `/stats`, and Prometheus `/metrics` endpoints.

---

## 8. Experiments & Verification Methodology

All seven experiments are automated via `Makefile` and `scripts/experiments/`:

| # | Experiment | Command | Kafka & Database Verification Evidence |
| :-: | :--- | :--- | :--- |
| 1 | **Parallel Consumer Processing** | `make exp1` | `kafka-consumer-groups.sh --describe` shows 3 pods owning 2 partitions each; PostgreSQL `GROUP BY processed_by_pod` proves parallel processing. |
| 2 | **Consumer Pod Failure** | `make exp2` | Force-deletes one `analytics-consumer` pod mid-batch; verifies rebalance, `LAG=0`, and all 40 events persisted in PostgreSQL. |
| 3 | **Repeated Event / Replay** | `make exp3` | Publishes identical `event_id` (`$12,500.00`) 4 times; verifies `net_balance = 12500.00`, `event_count = 1`, and duplicate-skip logs. |
| 4 | **Partition Key & Ordering** | `make exp4` | Sends 8 ordered events/account for 3 accounts; verifies `COUNT(DISTINCT kafka_partition) = 1` per account and monotonic `sequence_no` + `running_balance`. |
| 5 | **Invalid Event & DLQ** | `make exp5` | Injects malformed JSON + negative amount; verifies valid events continue unhindered, inspects `financial.transactions.dlq` & `dlq_audit_log`, and replays a repaired event. |
| 6 | **Offset Restart** | `make exp6` | Scales `statement-consumer` to 0, executes `--reset-offsets --shift-by -3 --execute`, restarts pods, and proves identical row count before and after replay. |
| 7 | **Bonus: Broker Failure & ISR Recovery** | `make exp7` | Continuously produces 50 events (`acks=all`, `min.insync.replicas=2`), deletes `kafka-1` mid-stream, verifies continuous ACKs with 2 ISR brokers, confirms `Isr: 0,1,2` after recovery, and verifies 50/50 events in PostgreSQL across all 3 consumers. |

*(Insert your captured terminal outputs / screenshots from running `make exp1` through `make exp7` on Minikube here before exporting to PDF.)*

---

## 9. Limitations & Production Considerations

- **Kafka Is Not the Authoritative Ledger:** Kafka acts solely as the durable, ordered event distribution layer. Authoritative balances, overdraft enforcement, and cross-account atomicity belong in the transactional database (`postgres`).
- **Single-Node Minikube Storage:** While the 3 Kafka brokers run as separate StatefulSet pods with independent PVCs, Minikube hosts them on a single VM; in production, brokers should be spread across separate availability zones using `topologySpreadConstraints`.
- **Transfer Target Ordering:** Keying by source `account_id` guarantees strict ordering for the sender's account; if strict cross-account balance ordering is required for high-frequency mutual transfers, a two-phase ledger or outbox pattern is recommended.
- **Security:** In-cluster traffic uses `PLAINTEXT` for local Minikube simplicity; production deployments should enable TLS encryption, SASL/SCRAM or mTLS authentication, and Kafka ACLs.
