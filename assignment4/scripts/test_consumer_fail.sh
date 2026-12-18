#!/usr/bin/env bash
set -euo pipefail

PRODUCER_URL="http://$(minikube ip):30080"
ACC="ACC-FAIL-$(date +%s)"

echo "=== Experiment 5: Consumer Pod Failure & Rebalance ($ACC) ==="
VICTIM_POD=$(kubectl get pods -n fin-events -l app=analytics-consumer -o jsonpath='{.items[0].metadata.name}')
echo "Streaming 20 deposits of 10.00 each (expected final balance: 200.00)..."
echo "Will kill consumer pod '$VICTIM_POD' mid-stream at event #7."

for i in $(seq 1 20); do
  curl -s -X POST "$PRODUCER_URL/transactions" \
    -H "Content-Type: application/json" \
    -d "{\"account_id\":\"$ACC\",\"event_type\":\"DEPOSIT\",\"amount\":10.00}" > /dev/null
  if [ "$i" -eq 7 ]; then
    echo "  -> Killing pod $VICTIM_POD!"
    kubectl delete pod "$VICTIM_POD" -n fin-events --grace-period=0 --force > /dev/null 2>&1 &
  fi
done

echo "Waiting for Deployment recovery and partition rebalance..."
kubectl rollout status deployment/analytics-consumer -n fin-events
sleep 6

echo ""
echo "--- Kafka Verification (rebalanced consumer group, LAG=0) ---"
kubectl exec -n fin-events kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-0.kafka-headless.fin-events.svc.cluster.local:9092 \
  --describe --group analytics-group

echo ""
echo "--- PostgreSQL Verification (expected: balance=200.00, tx_count=20) ---"
kubectl exec -n fin-events postgres-0 -- psql -U bankuser -d banking \
  -c "SELECT account_id, balance, tx_count FROM account_balances WHERE account_id = '$ACC';"
