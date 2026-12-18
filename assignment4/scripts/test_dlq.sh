#!/usr/bin/env bash
set -euo pipefail

PRODUCER_URL="http://$(minikube ip):30080"
ACC_OK="ACC-DLQ-OK-$(date +%s)"

echo "=== Experiment 4: Poison-Pill Isolation & Dead Letter Queue (DLQ) ==="
echo "1. Sending malformed JSON payload..."
curl -s -X POST "$PRODUCER_URL/transactions/raw" \
  -H "Content-Type: application/json" \
  -d '{"key":"BAD-JSON","payload":"{not-valid-json"}' > /dev/null

echo "2. Sending invalid negative amount..."
curl -s -X POST "$PRODUCER_URL/transactions/raw" \
  -H "Content-Type: application/json" \
  -d '{"key":"BAD-AMT","payload":"{\"event_id\":\"11111111-1111-1111-1111-111111111111\",\"account_id\":\"BAD-AMT\",\"event_type\":\"DEPOSIT\",\"amount\":-999}"}' > /dev/null

echo "3. Sending valid event immediately after ($ACC_OK, +250.00)..."
curl -s -X POST "$PRODUCER_URL/transactions" \
  -H "Content-Type: application/json" \
  -d "{\"account_id\":\"$ACC_OK\",\"event_type\":\"DEPOSIT\",\"amount\":250.00}" > /dev/null

sleep 4
echo ""
echo "--- Kafka DLQ Verification (financial-transactions-dlq) ---"
kubectl exec -n fin-events kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-0.kafka-headless.fin-events.svc.cluster.local:9092 \
  --topic financial-transactions-dlq --from-beginning --timeout-ms 4000 2>/dev/null | tail -n 4

echo ""
echo "--- PostgreSQL Verification (valid event must still be processed: balance=250.00) ---"
kubectl exec -n fin-events postgres-0 -- psql -U bankuser -d banking \
  -c "SELECT account_id, balance, tx_count FROM account_balances WHERE account_id = '$ACC_OK';"
