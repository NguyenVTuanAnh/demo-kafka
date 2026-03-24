#!/usr/bin/env bash
# =================================================================
# TC1 - SYNC THROUGHPUT: Measure throughput when using sync REST
# Usage: bash tc1-sync-throughput.sh [count]
# =================================================================

COUNT=${1:-1000}
ORDER_URL="http://localhost:8001"

echo "=========================================="
echo "TC1 - SYNC REST THROUGHPUT TEST"
echo "  Messages (Requests): $COUNT"
echo "  Target   : $ORDER_URL/api/test/sync-flood"
echo "=========================================="

echo ""
echo "[1/3] Resetting producer counter..."
curl -s -X DELETE "$ORDER_URL/api/test/status" | python3 -m json.tool 2>/dev/null || \
  curl -s -X DELETE "$ORDER_URL/api/test/status"

echo ""
echo "[2/3] Starting SYNC HTTP flood (this WILL be much slower due to blocking calls)..."
RESULT=$(curl -s "$ORDER_URL/api/test/sync-flood?count=$COUNT")
echo "$RESULT" | python3 -m json.tool 2>/dev/null || echo "$RESULT"

echo ""
echo "[3/3] Producer status:"
curl -s "$ORDER_URL/api/test/status" | python3 -m json.tool 2>/dev/null || \
  curl -s "$ORDER_URL/api/test/status"

echo ""
echo ">> Compare the 'throughputMsgPerSec' above with the async Kafka version!"
