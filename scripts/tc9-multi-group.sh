#!/usr/bin/env bash
# =================================================================
# TC9 - MULTI CONSUMER GROUP: 3 groups same topic, independent lag.
# payment (10ms delay), notification (100ms delay), analytics (500ms delay)
# Usage: bash tc9-multi-group.sh [count]
# =================================================================

COUNT=${1:-1000}
ORDER_URL="http://localhost:8001"
PAYMENT_URL="http://localhost:8004"
NOTIFICATION_URL="http://localhost:8003"
INVENTORY_URL="http://localhost:8002"
ANALYTICS_URL="http://localhost:8006"

echo "=========================================="
echo "TC9 - MULTI CONSUMER GROUP"
echo "Messages : $COUNT"
echo "Setup:"
echo "  payment-service      : 0ms delay (fast)"
echo "  notification-service : 100ms delay (medium)"
echo "  analytics-service    : 500ms delay (slow)"
echo "=========================================="

echo ""
echo "[1/5] Setting delays per service..."
curl -s -X POST "$PAYMENT_URL/api/test/delay?ms=10" > /dev/null
echo "  payment-service:      10ms"
curl -s -X POST "$NOTIFICATION_URL/api/test/delay?ms=100" > /dev/null
echo "  notification-service: 100ms"
echo "  analytics-service:    500ms (already set by CONSUMER_DELAY_MS env)"

echo ""
echo "[2/5] Sending $COUNT messages..."
curl -s "$ORDER_URL/api/test/flood?count=$COUNT&ratePerSec=-1" | \
  python3 -m json.tool 2>/dev/null || \
  curl -s "$ORDER_URL/api/test/flood?count=$COUNT&ratePerSec=-1"

echo ""
echo "[3/5] Polling stats every 5s for 30s..."
for i in $(seq 1 6); do
  echo ""
  echo "--- Poll $i (t=${i}*5s) ---"
  PAY=$(curl -s "$PAYMENT_URL/api/test/stats" 2>/dev/null)
  NOT=$(curl -s "$NOTIFICATION_URL/api/test/stats" 2>/dev/null)
  ANA=$(curl -s "$ANALYTICS_URL/api/test/stats" 2>/dev/null)

  PAY_CNT=$(echo "$PAY" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('processedCount',0))" 2>/dev/null || echo "?")
  NOT_CNT=$(echo "$NOT" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('processedCount',0))" 2>/dev/null || echo "?")
  ANA_CNT=$(echo "$ANA" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('processedCount',0))" 2>/dev/null || echo "?")

  echo "  payment-service      processed: $PAY_CNT / $COUNT"
  echo "  notification-service processed: $NOT_CNT / $COUNT"
  echo "  analytics-service    processed: $ANA_CNT / $COUNT"
  sleep 5
done

echo ""
echo "[4/5] Consumer group lag from Kafka:"
docker exec kafka1 kafka-consumer-groups.sh \
  --bootstrap-server kafka1:29092 \
  --describe --all-groups 2>/dev/null | grep "order-events"

echo ""
echo "[5/5] Cleanup: remove all delays..."
curl -s -X DELETE "$PAYMENT_URL/api/test/delay" > /dev/null
curl -s -X DELETE "$NOTIFICATION_URL/api/test/delay" > /dev/null

echo ""
echo "KEY INSIGHT:"
echo "  payment-service finishes first (fast consumer)"
echo "  analytics-service still catching up (slow consumer)"
echo "  >>> payment LAG=0 does NOT affect analytics LAG. Offsets are INDEPENDENT! <<<"
