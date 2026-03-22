#!/usr/bin/env bash
# =================================================================
# TC1 - THROUGHPUT: Measure how many messages/sec order-service can produce
# Usage: bash tc1-throughput.sh [count] [ratePerSec]
#   count      - number of messages (default: 50000)
#   ratePerSec - throttle rate; -1 = unlimited (default: -1)
# =================================================================

COUNT=${1:-50000}
RATE=${2:--1}
ORDER_URL="http://localhost:8001"

echo "=========================================="
echo "TC1 - THROUGHPUT TEST"
echo "  Messages : $COUNT"
echo "  Rate/sec : $RATE (-1 = unlimited)"
echo "  Target   : $ORDER_URL"
echo "=========================================="

# Reset counter first
echo ""
echo "[1/3] Resetting producer counter..."
curl -s -X DELETE "$ORDER_URL/api/test/status" | python3 -m json.tool 2>/dev/null || \
  curl -s -X DELETE "$ORDER_URL/api/test/status"

# Start flood test
echo ""
echo "[2/3] Starting flood (this may take a moment)..."
RESULT=$(curl -s "$ORDER_URL/api/test/flood?count=$COUNT&ratePerSec=$RATE")
echo "$RESULT" | python3 -m json.tool 2>/dev/null || echo "$RESULT"

# Check status
echo ""
echo "[3/3] Producer status:"
curl -s "$ORDER_URL/api/test/status" | python3 -m json.tool 2>/dev/null || \
  curl -s "$ORDER_URL/api/test/status"

echo ""
echo ">> Check Kafka UI: http://localhost:8888"
echo ">> Check consumer lag in Grafana: http://localhost:3000"
echo ">> Run inside kafka1 container for native perf test:"
echo "   docker exec kafka1 kafka-producer-perf-test \\"
echo "     --topic order-events --num-records 1000000 \\"
echo "     --record-size 1000 --throughput -1 \\"
echo "     --producer-props bootstrap.servers=kafka1:29092 acks=all"
