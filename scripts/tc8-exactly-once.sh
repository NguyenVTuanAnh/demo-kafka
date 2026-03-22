#!/usr/bin/env bash
# =================================================================
# TC8 - EXACTLY-ONCE: Kill kafka2 mid-transaction, verify 0 duplicates.
# payment-service has enable.idempotence=true in application.yaml.
# Usage: bash tc8-exactly-once.sh
# =================================================================

ORDER_URL="http://localhost:8001"
PAYMENT_URL="http://localhost:8004"

echo "=========================================="
echo "TC8 - EXACTLY-ONCE SEMANTICS"
echo "payment-service: enable.idempotence=true, retries=MAX"
echo "=========================================="

echo ""
echo "[1/5] Reset payment-service stats..."
# Nothing to reset server-side for DB, but restart payment counter
curl -s -X DELETE "$ORDER_URL/api/test/status" > /dev/null
echo "Producer counter reset."

echo ""
echo "[2/5] Send first 500 messages..."
curl -s "$ORDER_URL/api/test/flood?count=500&ratePerSec=-1" | \
  python3 -m json.tool 2>/dev/null || \
  curl -s "$ORDER_URL/api/test/flood?count=500&ratePerSec=-1"

echo ""
echo "[3/5] KILL kafka2 (leader for some partitions) mid-transaction..."
docker kill kafka2
echo "kafka2 DOWN!"

echo ""
echo "[4/5] Send next 500 messages (idempotent producer retries safely)..."
RESULT=$(curl -s "$ORDER_URL/api/test/flood?count=500&ratePerSec=-1")
echo "$RESULT" | python3 -m json.tool 2>/dev/null || echo "$RESULT"

echo ""
echo "[5/5] Check payment-service processed count vs produced count:"
echo ""
echo "Produced:"
curl -s "$ORDER_URL/api/test/status" | python3 -m json.tool 2>/dev/null || \
  curl -s "$ORDER_URL/api/test/status"
echo ""
echo "Consumed (payment-service):"
curl -s "$PAYMENT_URL/api/test/stats" | python3 -m json.tool 2>/dev/null || \
  curl -s "$PAYMENT_URL/api/test/stats"

echo ""
echo ">> Wait 10s for consumer to catch up then re-check..."
sleep 10
curl -s "$PAYMENT_URL/api/test/stats" | python3 -m json.tool 2>/dev/null || \
  curl -s "$PAYMENT_URL/api/test/stats"

echo ""
echo "EXPECTED: processedCount = 1000 (exactly, no duplicates, no missing)"
echo "KEY CONFIG in payment-service/application.yaml:"
echo "  spring.kafka.producer.properties.enable.idempotence: true"
echo "  spring.kafka.producer.retries: 2147483647"
echo ""
echo "[OPTIONAL] Restore kafka2: docker compose up -d kafka2"
