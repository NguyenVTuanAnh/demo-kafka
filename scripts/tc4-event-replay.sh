#!/usr/bin/env bash
# =================================================================
# TC4 - EVENT REPLAY: Reset consumer group offset to replay history.
# Scenario: New fraud-detection-service reads ALL past orders.
# Usage: bash tc4-event-replay.sh
# =================================================================

KAFKA_BIN="docker exec kafka1"
TOPIC="order-events"
BOOTSTRAP="kafka1:29092"

echo "=========================================="
echo "TC4 - EVENT REPLAY"
echo "Topic: $TOPIC"
echo "=========================================="

echo ""
echo "[1/4] Show current offset per group:"
$KAFKA_BIN kafka-consumer-groups.sh \
  --bootstrap-server $BOOTSTRAP \
  --describe --all-groups | grep "$TOPIC"

echo ""
echo "[2/4] Total messages in topic (all partitions):"
$KAFKA_BIN kafka-run-class.sh kafka.tools.GetOffsetShell \
  --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC --time -1 | \
  awk -F: '{sum += $3} END {print "Total messages: " sum}'

echo ""
echo "[3/4] Reset fraud-detection-group to EARLIEST (replay all history)..."
$KAFKA_BIN kafka-consumer-groups.sh \
  --bootstrap-server $BOOTSTRAP \
  --group fraud-detection-group \
  --topic $TOPIC \
  --reset-offsets --to-earliest \
  --execute

echo ""
echo "[4/4] After reset — fraud-detection-group will replay from beginning."
echo "      Stop and restart fraud-detection-service to trigger replay:"
echo "      docker compose restart fraud-detection-service"
echo ""
echo "      Or reset analytics-group to a specific timestamp:"
echo "      docker exec kafka1 kafka-consumer-groups.sh \\"
echo "        --bootstrap-server kafka1:29092 \\"
echo "        --group analytics-group \\"
echo "        --topic order-events \\"
echo "        --reset-offsets --to-datetime 2025-01-01T00:00:00.000 \\"
echo "        --execute"
echo ""
echo "KEY POINT: REST/RPC cannot replay history. Kafka retains all events on disk."
