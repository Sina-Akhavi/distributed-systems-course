#!/usr/bin/env bash
set -euo pipefail

PRODUCER_URL="http://$(minikube ip):30080"
ACC="ACC-ORDER-$(date +%s)"

echo "=== Experiment 1: Partitioning & Per-Account Ordering ($ACC) ==="
echo "Sending 5 sequential events: +1000, -200, +500, -100, +300 (expected balance: 1500.00)"

for pair in "DEPOSIT:1000" "WITHDRAWAL:200" "DEPOSIT:500" "WITHDRAWAL:100" "DEPOSIT:300"; do
  TYPE="${pair%%:*}"
  AMT="${pair##*:}"
  RESP=$(curl -s -X POST "$PRODUCER_URL/transactions" \
    -H "Content-Type: application/json" \
    -d "{\"account_id\":\"$ACC\",\"event_type\":\"$TYPE\",\"amount\":$AMT}")
  echo "  Produced $TYPE $AMT -> $(echo "$RESP" | grep -o '"partition":[0-9]*,"offset":[0-9]*')"
done

sleep 3
echo ""
echo "--- Kafka Verification (all keys for $ACC must share the same partition) ---"
(kubectl exec -n fin-events kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-0.kafka-headless.fin-events.svc.cluster.local:9092 \
  --topic financial-transactions --from-beginning --timeout-ms 4000 \
  --property print.partition=true --property print.key=true --property print.offset=true 2>/dev/null || true) \
  | grep "$ACC"

echo ""
echo "--- PostgreSQL Verification (expected: balance=1500.00, tx_count=5) ---"
kubectl exec -n fin-events postgres-0 -- psql -U bankuser -d banking \
  -c "SELECT account_id, balance, tx_count FROM account_balances WHERE account_id = '$ACC';"
