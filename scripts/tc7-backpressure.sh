#!/usr/bin/env bash
# =================================================================
# TC7 - BACKPRESSURE: Inject 500ms delay into payment-service consumer,
#                     show consumer lag grows while producer is unaffected.
# Usage: bash tc7-backpressure.sh
# =================================================================

ORDER_URL="http://localhost:8001"
PAYMENT_URL="http://localhost:8004"

echo "=========================================="
echo "TC7 - BACKPRESSURE TEST"
echo "=========================================="

echo ""
echo "[1/6] Current payment-service stats (baseline):"
curl -s "$PAYMENT_URL/api/test/stats" | python3 -m json.tool 2>/dev/null || curl -s "$PAYMENT_URL/api/test/stats"

echo ""
echo "[2/6] Injecting 500ms delay into payment-service consumer..."
curl -s -X POST "$PAYMENT_URL/api/test/delay?ms=500" | python3 -m json.tool 2>/dev/null || \
  curl -s -X POST "$PAYMENT_URL/api/test/delay?ms=500"

echo ""
echo "[3/6] Starting continuous flood (5000 messages, unlimited rate)..."
echo "      >>> Producer should NOT be blocked <<<"
curl -s "$ORDER_URL/api/test/flood?count=5000&ratePerSec=-1" | \
  python3 -m json.tool 2>/dev/null || \
  curl -s "$ORDER_URL/api/test/flood?count=5000&ratePerSec=-1"

echo ""
echo "[4/6] Snapshot - consumer lag visible in payment-service stats:"
sleep 2
for i in 1 2 3; do
  echo "  Poll $i/3:"
  curl -s "$PAYMENT_URL/api/test/stats" | python3 -m json.tool 2>/dev/null || curl -s "$PAYMENT_URL/api/test/stats"
  sleep 3
done

echo ""
echo "[5/6] Removing delay from payment-service..."
curl -s -X DELETE "$PAYMENT_URL/api/test/delay" | python3 -m json.tool 2>/dev/null || \
  curl -s -X DELETE "$PAYMENT_URL/api/test/delay"

echo ""
echo "[6/6] Consumer will now auto-recover and drain the backlog."
echo "      Monitor recovery in Kafka UI: http://localhost:8888"
echo "      Monitor Grafana lag drop:     http://localhost:3000"
echo ""
echo "KEY INSIGHT:"
echo "  - Producer sent 5000 messages in ~N ms (unaffected by slow consumer)"
echo "  - Consumer lag grew during delay"
echo "  - After removing delay, consumer self-healed — no data lost"
echo ""
echo "KAFKA CONSUMER LAG (real-time):"
echo "docker exec kafka1 kafka-consumer-groups.sh \\"
echo "  --bootstrap-server kafka1:29092 \\"
echo "  --group payment-service --describe"
