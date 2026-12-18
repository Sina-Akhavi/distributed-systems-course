# Assignment 4: Real-Time Financial Event Processing with Apache Kafka on Kubernetes

## 1. Architecture Overview
An event-driven financial transaction processing platform deployed on Kubernetes (Minikube) using **Apache Kafka (KRaft mode)** and **PostgreSQL**.

| Component | Tech Stack | K8s Workload | Role |
| :--- | :--- | :--- | :--- |
| **Kafka Broker** | `apache/kafka:3.9.0` (KRaft) | `StatefulSet` + Headless `Service` + PVC | Event streaming backbone (`financial-transactions` & `financial-transactions-dlq`, 3 partitions each) |
| **PostgreSQL** | `postgres:16-alpine` | `StatefulSet` + `Service` + PVC | Authoritative store for account balances, fraud alerts, and deduplication (`processed_events`) |
| **Producer** | Python / FastAPI / `confluent-kafka` | `Deployment` + `NodePort` Service (`30080`) | Publishes transaction events keyed by `account_id` (`acks=all`, `enable.idempotence=True`) |
| **Analytics Consumer** | Python / `confluent-kafka` / `psycopg2` | `Deployment` (3 replicas, `analytics-group`) | Computes per-account balances and transaction counts |
| **Fraud Consumer** | Python / `confluent-kafka` / `psycopg2` | `Deployment` (2 replicas, `fraud-group`) | Independently flags transactions >= `10000` |

## 2. Container Registry Images (GHCR)
* `ghcr.io/sina-akhavi/fin-producer:v1`
* `ghcr.io/sina-akhavi/fin-analytics-consumer:v1`
* `ghcr.io/sina-akhavi/fin-fraud-consumer:v1`

## 3. Correctness & Reliability Guarantees
* **Durability:** Producer uses `acks=all` and `enable.idempotence=True`. Kafka and PostgreSQL run as `StatefulSet`s backed by PersistentVolumeClaims.
* **Per-Account Ordering:** All events are produced with `key = account_id`, routing every event for a given account to the same partition in strict offset order.
* **Idempotency & Safe Replay:** Consumers disable auto-commit (`enable.auto.commit=False`). Each event is processed inside a single PostgreSQL transaction that inserts `(event_id, consumer_group)` into `processed_events` with `ON CONFLICT DO NOTHING`. Offsets are committed manually only after the DB transaction commits.
* **Retry & Dead Letter Queue (DLQ):** Permanent validation/JSON errors are immediately routed to `financial-transactions-dlq` with error metadata and the offset is committed so poison pills never cause infinite loops. Transient errors retry with exponential backoff (`MAX_RETRIES=3`) before falling back to the DLQ.
* **Observability & Config:** Non-sensitive config is stored in `ConfigMap/app-config`; DB credentials in `Secret/db-secret`. All services emit structured JSON logs to `stdout` and expose Kubernetes liveness/readiness probes.

## 4. Deployment
```bash
minikube start --cpus=2 --memory=4096
kubectl apply -f k8s/00-config.yaml
kubectl apply -f k8s/01-postgres.yaml
kubectl apply -f k8s/02-kafka.yaml
kubectl apply -f k8s/03-topics-job.yaml
kubectl apply -f k8s/04-apps.yaml
```

## 5. Verification Experiments
Every script verifies outcomes directly against **Kafka** (partitions, offsets, lag, DLQ) and **PostgreSQL** state:

```bash
./scripts/test_ordering.sh       # 1. Partition key hashing & per-account balance ordering
./scripts/test_parallel.sh       # 2. Parallel consumption (3 pods / 3 partitions) & independent groups
./scripts/test_idempotency.sh    # 3. Duplicate event_id delivery & full offset replay to earliest
./scripts/test_dlq.sh            # 4. Poison-pill isolation into DLQ without blocking valid events
./scripts/test_consumer_fail.sh  # 5. Mid-stream consumer pod kill, rebalance & zero event loss
```
