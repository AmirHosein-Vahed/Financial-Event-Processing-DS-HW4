# =============================================================================
# Distributed Systems - Assignment 4: Real-Time Financial Event Processing
# Easy-to-use Makefile for Minikube, Kubernetes, Docker Compose & Experiments
# =============================================================================
SHELL := /bin/sh
NS := financial-events
REGISTRY ?=
IMAGE_TAG ?= latest
MINIKUBE_CPUS ?= 4
MINIKUBE_MEMORY ?= 6144

ifeq ($(REGISTRY),)
  IMG_PREFIX := ds-hw4-
else
  IMG_PREFIX := $(REGISTRY)/ds-hw4-
endif

SERVICES := producer analytics-consumer fraud-consumer statement-consumer
KAFKA_BOOTSTRAP := kafka-0.kafka-headless.$(NS).svc.cluster.local:9092,kafka-1.kafka-headless.$(NS).svc.cluster.local:9092,kafka-2.kafka-headless.$(NS).svc.cluster.local:9092

.PHONY: help minikube-start minikube-stop minikube-status build-images push-images \
        k8s-deploy k8s-wait k8s-status k8s-logs k8s-clean port-forward \
        compose-up compose-up-ui compose-down compose-logs \
        kafka-topics kafka-groups kafka-dlq-inspect db-summary db-reset \
        exp1 exp2 exp3 exp4 exp5 exp6 exp7 exp-all test validate-k8s

help: ## Show available Make targets
	@echo "Financial Event Processing Platform (Kafka on Minikube) - Make Targets"
	@echo "======================================================================"
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

# -----------------------------------------------------------------------------
# Minikube Lifecycle
# -----------------------------------------------------------------------------
minikube-start: ## Start Minikube cluster sized for 3-broker Kafka + Postgres + services
	minikube start --cpus=$(MINIKUBE_CPUS) --memory=$(MINIKUBE_MEMORY) --driver=docker
	minikube status

minikube-stop: ## Stop Minikube cluster
	minikube stop

minikube-status: ## Show Minikube and kubectl context status
	minikube status
	kubectl cluster-info

# -----------------------------------------------------------------------------
# Container Images (Minikube Docker Daemon & Optional Registry Push)
# -----------------------------------------------------------------------------
build-images: ## Build all 4 service Docker images directly inside Minikube's Docker daemon
	@eval $$(minikube -p minikube docker-env) && \
	for svc in $(SERVICES); do \
		echo ">>> Building $(IMG_PREFIX)$$svc:$(IMAGE_TAG)..."; \
		docker build -f services/$$svc/Dockerfile -t $(IMG_PREFIX)$$svc:$(IMAGE_TAG) .; \
	done
	@echo "All images built inside Minikube Docker daemon."

build-images-local: ## Build all 4 service Docker images on host Docker daemon
	@for svc in $(SERVICES); do \
		echo ">>> Building $(IMG_PREFIX)$$svc:$(IMAGE_TAG)..."; \
		docker build -f services/$$svc/Dockerfile -t $(IMG_PREFIX)$$svc:$(IMAGE_TAG) .; \
	done

push-images: ## Build and push images to container registry (usage: make push-images REGISTRY=docker.io/youruser)
	@test -n "$(REGISTRY)" || (echo "ERROR: Set REGISTRY=<dockerhub-user or ghcr.io/user>"; exit 1)
	@for svc in $(SERVICES); do \
		echo ">>> Building & pushing $(IMG_PREFIX)$$svc:$(IMAGE_TAG)..."; \
		docker build -f services/$$svc/Dockerfile -t $(IMG_PREFIX)$$svc:$(IMAGE_TAG) .; \
		docker push $(IMG_PREFIX)$$svc:$(IMAGE_TAG); \
	done

# -----------------------------------------------------------------------------
# Kubernetes Deployment (Minikube)
# -----------------------------------------------------------------------------
k8s-deploy: ## Deploy namespace, ConfigMaps, Secrets, Postgres, 3-broker Kafka, topics, and all services
	kubectl apply -f k8s/00-namespace.yaml
	kubectl apply -f k8s/01-configmap.yaml
	kubectl apply -f k8s/02-secrets.yaml
	kubectl apply -f k8s/03-postgres.yaml
	kubectl apply -f k8s/04-kafka.yaml
	@echo ">>> Waiting for PostgreSQL and 3-broker Kafka StatefulSets..."
	kubectl -n $(NS) rollout status statefulset/postgres --timeout=180s
	kubectl -n $(NS) rollout status statefulset/kafka --timeout=300s
	@echo ">>> Initializing replicated Kafka topics..."
	kubectl -n $(NS) delete job kafka-topic-init --ignore-not-found=true
	kubectl apply -f k8s/05-kafka-init-job.yaml
	kubectl -n $(NS) wait --for=condition=complete job/kafka-topic-init --timeout=180s
	@echo ">>> Deploying Producer and Consumer services..."
	kubectl apply -f k8s/06-producer.yaml
	kubectl apply -f k8s/07-analytics-consumer.yaml
	kubectl apply -f k8s/08-fraud-consumer.yaml
	kubectl apply -f k8s/09-statement-consumer.yaml
	$(MAKE) k8s-wait

k8s-wait: ## Wait for all application Deployments to become Ready
	kubectl -n $(NS) rollout status deployment/producer --timeout=120s
	kubectl -n $(NS) rollout status deployment/analytics-consumer --timeout=120s
	kubectl -n $(NS) rollout status deployment/fraud-consumer --timeout=120s
	kubectl -n $(NS) rollout status deployment/statement-consumer --timeout=120s
	$(MAKE) k8s-status

k8s-status: ## Show pods, services, statefulsets, deployments, and PVCs in financial-events
	kubectl -n $(NS) get pods,svc,sts,deploy,pvc -o wide

k8s-logs: ## Tail recent logs from Producer and all Consumer services
	kubectl -n $(NS) logs -l app=producer --tail=20
	kubectl -n $(NS) logs -l app=analytics-consumer --tail=20
	kubectl -n $(NS) logs -l app=fraud-consumer --tail=20
	kubectl -n $(NS) logs -l app=statement-consumer --tail=20

port-forward: ## Port-forward Producer API to http://localhost:8000 (Swagger at /docs)
	@echo "Forwarding Producer API to http://localhost:8000 (Ctrl+C to stop)..."
	kubectl -n $(NS) port-forward svc/producer 8000:8000

k8s-clean: ## Delete the entire financial-events namespace and all resources
	kubectl delete namespace $(NS) --ignore-not-found=true

# -----------------------------------------------------------------------------
# Local Docker Compose Stack
# -----------------------------------------------------------------------------
compose-up: ## Start 3-broker Kafka + Postgres + services locally with Docker Compose
	docker compose up -d --build

compose-up-ui: ## Start Docker Compose stack + Kafka UI on http://localhost:8080
	docker compose --profile ui up -d --build

compose-down: ## Stop and remove Docker Compose stack and volumes
	docker compose --profile ui down -v

compose-logs: ## Follow Docker Compose logs
	docker compose logs -f --tail=50

# -----------------------------------------------------------------------------
# Kafka & PostgreSQL Observability Helpers (Minikube)
# -----------------------------------------------------------------------------
kafka-topics: ## Describe Kafka topics, partitions, leaders, replicas, and ISR
	kubectl -n $(NS) exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
		--bootstrap-server $(KAFKA_BOOTSTRAP) --describe

kafka-groups: ## Describe all Consumer Groups, partition assignments, offsets, and lag
	@for grp in financial-analytics-group fraud-detection-group transaction-statement-group; do \
		echo ">>> Consumer Group: $$grp"; \
		kubectl -n $(NS) exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
			--bootstrap-server $(KAFKA_BOOTSTRAP) --describe --group $$grp || true; \
		echo ""; \
	done

kafka-dlq-inspect: ## Inspect messages currently in financial.transactions.dlq
	kubectl -n $(NS) exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server $(KAFKA_BOOTSTRAP) \
		--topic financial.transactions.dlq \
		--from-beginning --property print.headers=true --timeout-ms 5000 || true

db-summary: ## Show row counts and sample financial analytics/alerts/statements in PostgreSQL
	kubectl -n $(NS) exec statefulset/postgres -- psql -U finuser -d financial_events -c "SELECT * FROM v_platform_summary;"
	kubectl -n $(NS) exec statefulset/postgres -- psql -U finuser -d financial_events -c "SELECT account_id, total_deposits, total_withdrawals, net_balance, event_count FROM account_analytics ORDER BY updated_at DESC LIMIT 10;"
	kubectl -n $(NS) exec statefulset/postgres -- psql -U finuser -d financial_events -c "SELECT account_id, amount, risk_score, severity, reasons FROM fraud_alerts ORDER BY id DESC LIMIT 10;"

db-reset: ## Truncate all application tables in PostgreSQL (useful between clean demo runs)
	kubectl -n $(NS) exec statefulset/postgres -- psql -U finuser -d financial_events -c \
		"TRUNCATE analytics_processed_events, account_analytics, fraud_processed_events, fraud_alerts, statement_entries, dlq_audit_log RESTART IDENTITY;"

# -----------------------------------------------------------------------------
# Assignment 4 Experiments (6 Required + Bonus #7)
# -----------------------------------------------------------------------------
exp1: ## Run Experiment 1: Parallel Consumer Processing
	bash scripts/experiments/exp1_parallel_consumers.sh

exp2: ## Run Experiment 2: Consumer Pod Failure & Rebalancing
	bash scripts/experiments/exp2_consumer_failure.sh

exp3: ## Run Experiment 3: Repeated Event / Replay (Idempotency)
	bash scripts/experiments/exp3_replay_idempotency.sh

exp4: ## Run Experiment 4: Partition Key & Per-Account Ordering
	bash scripts/experiments/exp4_partition_key_ordering.sh

exp5: ## Run Experiment 5: Invalid Event & DLQ Isolation + Recovery
	bash scripts/experiments/exp5_invalid_event_dlq.sh

exp6: ## Run Experiment 6: Offset Restart & Replay Behavior
	bash scripts/experiments/exp6_offset_restart.sh

exp7: ## Run Experiment 7 (BONUS): 3-Broker Kafka Replication & Broker Failure/Recovery
	bash scripts/experiments/exp7_bonus_broker_failure.sh

exp-all: exp1 exp2 exp3 exp4 exp5 exp6 exp7 ## Run all 6 required experiments + Bonus Experiment 7

# -----------------------------------------------------------------------------
# Local Verification & Unit Tests
# -----------------------------------------------------------------------------
test: ## Run Python unit tests (event validation, fraud rules, metrics, config)
	python3 -m unittest discover -s tests -v

validate-k8s: ## Validate YAML syntax of all Kubernetes manifests and docker-compose.yml
	python3 -c "import glob, yaml; [list(yaml.safe_load_all(open(f))) for f in sorted(glob.glob('k8s/*.yaml')) + ['docker-compose.yml']]; print('All YAML manifests valid!')"
