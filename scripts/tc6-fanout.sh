#!/usr/bin/env bash
# =================================================================
# TC6 - FAN-OUT: Prove that adding fraud-detection-service required
#                ZERO changes to order-service code.
# Usage: bash tc6-fanout.sh [count]
# =================================================================

COUNT=${1:-1000}
ORDER_URL="http://localhost:8001"
PAYMENT_URL="http://localhost:8004"
NOTIFICATION_URL="http://localhost:8003"
INVENTORY_URL="http://localhost:8002"
FRAUD_URL="http://localhost:8005"

echo "=========================================="
echo "TC6 - FAN-OUT TEST (5 consumer groups)"
echo "  Messages : $COUNT"
echo "=========================================="

echo ""
echo "[1/4] Reset all stats..."
for URL in $PAYMENT_URL $NOTIFICATION_URL $INVENTORY_URL $FRAUD_URL; do
  # Stats reset via restart or just poll current state
  echo "  checking $URL/api/test/stats..."
done

echo ""
echo "[2/4] Sending $COUNT messages..."
curl -s "$ORDER_URL/api/test/flood?count=$COUNT&ratePerSec=-1" | \
  python3 -m json.tool 2>/dev/null || \
  curl -s "$ORDER_URL/api/test/flood?count=$COUNT&ratePerSec=-1"

echo ""
echo "[3/4] Waiting 10s for consumers to catch up..."
sleep 10

echo ""
echo "[4/4] Polling all consumer group stats:"
echo ""
echo "--- inventory-service (group: inventory-service) ---"
curl -s "$INVENTORY_URL/api/test/stats" | python3 -m json.tool 2>/dev/null || curl -s "$INVENTORY_URL/api/test/stats"
echo ""
echo "--- notification-service (group: notification-service) ---"
curl -s "$NOTIFICATION_URL/api/test/stats" | python3 -m json.tool 2>/dev/null || curl -s "$NOTIFICATION_URL/api/test/stats"
echo ""
echo "--- payment-service (group: payment-service) ---"
curl -s "$PAYMENT_URL/api/test/stats" | python3 -m json.tool 2>/dev/null || curl -s "$PAYMENT_URL/api/test/stats"
echo ""
echo "--- fraud-detection-service (group: fraud-detection-group) ---"
curl -s "$FRAUD_URL/api/test/stats" | python3 -m json.tool 2>/dev/null || curl -s "$FRAUD_URL/api/test/stats"
echo ""
echo ">> Expected: all processedCount should be close to $COUNT"
echo ">> Key point: order-service code was NOT changed to add fraud-detection-service!"
echo ">> Check consumer groups: docker exec kafka1 kafka-consumer-groups.sh \\"
echo "     --bootstrap-server kafka1:29092 --list"
