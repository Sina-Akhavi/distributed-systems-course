#!/usr/bin/env bash
set -euo pipefail

PRODUCER_URL="http://$(minikube ip):30080"
ACC="ACC-IDEMP-$(date +%s)"
EVENT_ID=$(python3 -c "import uuid; print(uuid.uuid4())")

echo "=== Experiment 3: Idempotency & Offset Replay ($ACC | event_id=$EVENT_ID) ==="
echo "Part A: Producing the EXACT SAME event_id twice (+500.00 each time)..."
for i in 1 2; do
  curl -s -X POST "$PRODUCER_URL/transactions" \
    -H "Content-Type: application/json" \
    -d "{\"event_id\":\"$EVENT_ID\",\"account_id\":\"$ACC\",\"event_type\":\"DEPOSIT\",\"amount\":500.00}" > /dev/null
  echo "  Send #$i acknowledged."
done

sleep 3
echo "--- DB state after duplicate delivery (expected: balance=500.00, tx_count=1) ---"
kubectl exec -n fin-events postgres-0 -- psql -U bankuser -d banking \
  -c "SELECT account_id, balance, tx_count FROM account_balances WHERE account_id = '$ACC';"

echo ""
echo "Part B: Resetting analytics-group offsets to earliest (full topic replay)..."
kubectl scale deployment analytics-consumer -n fin-events --replicas=0
kubectl rollout status deployment/analytics-consumer -n fin-events
sleep 3

kubectl exec -n fin-events kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-0.kafka-headless.fin-events.svc.cluster.local:9092 \
  --group analytics-group --topic financial-transactions \
  --reset-offsets --to-earliest --execute

kubectl scale deployment analytics-consumer -n fin-events --replicas=3
kubectl rollout status deployment/analytics-consumer -n fin-events
sleep 5

echo "--- Kafka offsets after replay ---"
kubectl exec -n fin-events kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-0.kafka-headless.fin-events.svc.cluster.local:9092 \
  --describe --group analytics-group

echo "--- DB state after full replay (MUST still be balance=500.00, tx_count=1) ---"
kubectl exec -n fin-events postgres-0 -- psql -U bankuser -d banking \
  -c "SELECT account_id, balance, tx_count FROM account_balances WHERE account_id = '$ACC';"
