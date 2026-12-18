#!/usr/bin/env bash
set -euo pipefail

PRODUCER_URL="http://$(minikube ip):30080"

echo "=== Experiment 2: Parallel Consumption (3 Replicas / 3 Partitions) ==="
kubectl scale deployment analytics-consumer -n fin-events --replicas=3
kubectl rollout status deployment/analytics-consumer -n fin-events

echo "Sending batch of 30 events across 10 accounts..."
curl -s -X POST "$PRODUCER_URL/transactions/batch" \
  -H "Content-Type: application/json" \
  -d '{"count":30,"accounts":10}' > /dev/null
echo "Batch acknowledged by Kafka."

sleep 4
echo ""
echo "--- Kafka Verification: analytics-group (3 partitions across 3 pods, LAG=0) ---"
kubectl exec -n fin-events kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-0.kafka-headless.fin-events.svc.cluster.local:9092 \
  --describe --group analytics-group

echo ""
echo "--- Kafka Verification: fraud-group (independent group & offsets) ---"
kubectl exec -n fin-events kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-0.kafka-headless.fin-events.svc.cluster.local:9092 \
  --describe --group fraud-group

echo ""
echo "--- PostgreSQL Verification: Processed event counts per consumer group ---"
kubectl exec -n fin-events postgres-0 -- psql -U bankuser -d banking \
  -c "SELECT consumer_group, COUNT(*) AS unique_events_processed FROM processed_events GROUP BY consumer_group;"
