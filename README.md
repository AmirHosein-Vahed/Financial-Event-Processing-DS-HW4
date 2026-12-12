# Real-Time Financial Event Processing with Apache Kafka on Kubernetes

**Distributed Systems — Assignment 4 (IUST)**  
Event-Driven Architecture, Stream Processing, Reliability, and Multi-Broker Kafka Replication (Bonus) on Minikube.

## Architecture Overview

The platform deploys a **3-broker Apache Kafka cluster (KRaft mode)** and **PostgreSQL** as Kubernetes StatefulSets with PersistentVolumeClaims, alongside four containerized Python microservices:

| Component | Kind | Replicas | Consumer Group / Role |
| :--- | :--- | :---: | :--- |
| **Kafka (`apache/kafka:3.8.1`)** | StatefulSet + Headless & ClusterIP Services + PDB | 3 | KRaft 3-broker cluster (`RF=3`, `min.insync.replicas=2`) |
| **PostgreSQL (`postgres:16-alpine`)** | StatefulSet + ClusterIP Service + PVC | 1 | Authoritative consumer persistence & deduplication store |
| **Producer (`services/producer`)** | Deployment + NodePort Service (`30080`) | 1 | FastAPI event ingestion (`acks=all`, `enable.idempotence=true`) |
| **Financial Analytics (`services/analytics-consumer`)** | Deployment + ClusterIP Service | 3 | `financial-analytics-group` (per-account totals & balances) |
| **Fraud Detection (`services/fraud-consumer`)** | Deployment + ClusterIP Service | 2 | `fraud-detection-group` (real-time risk scoring & alerts) |
| **Transaction Statement (`services/statement-consumer`)** | Deployment + ClusterIP Service | 2 | `transaction-statement-group` (ordered running-balance ledger) |

### Topics & Reliability Configuration
- **`financial.transactions`**: **6 partitions**, **replication factor 3**, `min.insync.replicas=2`, keyed by `account_id` to guarantee strict per-account ordering.
- **`financial.transactions.dlq`**: **3 partitions**, **replication factor 3**, `min.insync.replicas=2` for isolating malformed or unprocessable events with full diagnostic headers (`x-dlq-source-service`, `x-dlq-reason`, `x-dlq-original-partition`, `x-dlq-original-offset`).
- **Idempotency & Offsets**: All consumers use manual synchronous offset commits (`enable.auto.commit=False`) executed **only after** atomic PostgreSQL commits (`ON CONFLICT (event_id) DO NOTHING`) or DLQ publication.

---

## Quick Start on Minikube (Recommended)

Prerequisites: `docker`, `minikube`, `kubectl`, `make`.

```bash
# 1. Start Minikube sized for 3-broker Kafka + Postgres + 4 services
make minikube-start

# 2. Build all 4 service images directly inside Minikube's Docker daemon
make build-images

# 3. Deploy Kafka (3 brokers), Postgres, topics Job, Producer, and all 3 Consumers
make k8s-deploy

# 4. Verify all pods, services, and PVCs are Ready
make k8s-status
```

### Interactive Producer API (Optional)
```bash
make port-forward
# Open Swagger UI at http://localhost:8000/docs
```

---

## Running All 6 Required Experiments + Bonus Experiment 7

Each script runs repeatable commands and verifies outcomes directly from **Kafka topic/consumer-group state** and **PostgreSQL tables**:

```bash
make exp1    # Experiment 1: Parallel Consumer Processing (3 replicas across 6 partitions)
make exp2    # Experiment 2: Consumer Pod Failure & Rebalancing
make exp3    # Experiment 3: Repeated Event / Replay (Idempotency)
make exp4    # Experiment 4: Partition Key & Per-Account Ordering
make exp5    # Experiment 5: Invalid Event & DLQ Isolation + Recovery
make exp6    # Experiment 6: Offset Restart & Replay Behavior
make exp7    # Experiment 7 (BONUS): 3-Broker Kafka Failure & ISR Recovery

# Or run all seven sequentially:
make exp-all
```

### Useful Inspection Commands
```bash
make kafka-topics       # Show topic partitions, leaders, replicas, and ISR
make kafka-groups       # Show consumer group assignments, offsets, and lag
make kafka-dlq-inspect  # Inspect messages and headers in financial.transactions.dlq
make db-summary         # View PostgreSQL summary counts, balances, and fraud alerts
make db-reset           # Truncate application tables between clean demo runs
make k8s-logs           # Tail structured JSON logs from all services
make test               # Run Python unit tests
make validate-k8s       # Validate all YAML manifests
```

---

## Local Development with Docker Compose

You can also run the full 3-broker KRaft Kafka cluster, PostgreSQL, and all services locally:

```bash
make compose-up      # Start 3-broker Kafka + Postgres + services
make compose-up-ui   # Same + Kafka UI at http://localhost:8080
make compose-logs    # Follow logs
make compose-down    # Stop and remove containers & volumes
```

---

## Pushing Images to a Container Registry

For the Container Registry deliverable (Docker Hub or GitHub Container Registry):

```bash
make push-images REGISTRY=docker.io/<your-username> IMAGE_TAG=v1.0.0
```

Then update the `image:` references in `k8s/06-producer.yaml` through `k8s/09-statement-consumer.yaml` (or record the exact pushed image tags in your submission).

---

## Project Structure

```text
├── Makefile                        # One-command Minikube, Compose, inspection, and experiment targets
├── docker-compose.yml              # Local 3-broker KRaft Kafka + Postgres + services stack
├── db/init.sql                     # PostgreSQL schema with event_id uniqueness constraints
├── docs/TECHNICAL_REPORT.md        # Technical report covering architecture, design, and experiments
├── k8s/                            # Reproducible Kubernetes manifests (Namespace → Consumers)
├── scripts/
│   ├── common_env.sh               # Shared kubectl/psql/kafka CLI helpers
│   ├── dlq_tool.py                 # DLQ inspection and recovery CLI
│   └── experiments/                # Repeatable scripts for Experiments 1–6 + Bonus 7
├── services/
│   ├── common/                     # Shared models, validation, Kafka/DB/metrics/JSON logging
│   ├── producer/                   # FastAPI Kafka Producer service
│   ├── analytics-consumer/         # Financial Analytics consumer (financial-analytics-group)
│   ├── fraud-consumer/             # Fraud Detection consumer (fraud-detection-group)
│   └── statement-consumer/         # Transaction Statement consumer (transaction-statement-group)
└── tests/                          # Python unit test suite
```
