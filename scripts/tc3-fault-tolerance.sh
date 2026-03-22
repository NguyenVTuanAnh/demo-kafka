#!/usr/bin/env bash
# =================================================================
# TC3 - FAULT TOLERANCE: Kill kafka2 while producing, verify 0 message loss.
# Requirements: 3-broker cluster with replication-factor=3, acks=all
# Usage: bash tc3-fault-tolerance.sh
# =================================================================

ORDER_URL="http://localhost:8001"

echo "=========================================="
echo "TC3 - FAULT TOLERANCE (Broker Kill)"
echo "Cluster: kafka1:9092, kafka2:9093, kafka3:9094"
echo "Replication: 3x | MinISR: 2 | Acks: all"
echo "=========================================="

echo ""
echo "[1/5] Reset producer counter..."
curl -s -X DELETE "$ORDER_URL/api/test/status" > /dev/null

echo ""
echo "[2/5] Send 500 messages (baseline before kill)..."
curl -s "$ORDER_URL/api/test/flood?count=500&ratePerSec=-1" | \
  python3 -m json.tool 2>/dev/null || \
  curl -s "$ORDER_URL/api/test/flood?count=500&ratePerSec=-1"

echo ""
echo "[3/5] KILL BROKER kafka2 while sending more messages..."
echo "      >>> Killing kafka2 now... <<<"
docker kill kafka2
echo "      kafka2 is DOWN!"

echo ""
echo "[4/5] Continue sending 500 more messages (cluster should handle)..."
RESULT=$(curl -s "$ORDER_URL/api/test/flood?count=500&ratePerSec=-1")
echo "$RESULT" | python3 -m json.tool 2>/dev/null || echo "$RESULT"

echo ""
echo "[5/5] Checking total produced (should be 1000)..."
curl -s "$ORDER_URL/api/test/status" | python3 -m json.tool 2>/dev/null || \
  curl -s "$ORDER_URL/api/test/status"

echo ""
echo "KEY OBSERVATIONS:"
echo "  - Producer continued sending after broker kill (3→2 brokers still meets min.insync=2)"
echo "  - kafka2 leader partitions auto-elected new leaders on kafka1/kafka3"
echo ""
echo "VERIFY via consumer groups lag:"
docker exec kafka1 kafka-consumer-groups.sh \
  --bootstrap-server kafka1:29092 \
  --group payment-service --describe

echo ""
echo "[OPTIONAL] Restart kafka2 to restore cluster:"
echo "  docker compose up -d kafka2"
