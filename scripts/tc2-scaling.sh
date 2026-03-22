#!/usr/bin/env bash
# =================================================================
# TC2 - HORIZONTAL SCALING: Add more payment-service instances,
#                           Kafka auto-rebalances partitions in <5s.
# Usage: bash tc2-scaling.sh
# NOTE: Uses docker-compose scale to add replicas.
# =================================================================

echo "=========================================="
echo "TC2 - HORIZONTAL SCALING TEST"
echo "Topic: order-events (3 partitions)"
echo "=========================================="

echo ""
echo "[STEP 1] Current consumer group state (1 payment-service):"
docker exec kafka1 kafka-consumer-groups.sh \
  --bootstrap-server kafka1:29092 \
  --group payment-service --describe

echo ""
echo "[STEP 2] Starting continuous producer (background)..."
echo "         Press Ctrl+C to stop producer when done."
echo ""
echo "         Run this in another terminal:"
echo "         while true; do"
echo "           curl -s 'http://localhost:8001/api/test/flood?count=100&ratePerSec=50' > /dev/null"
echo "           sleep 2"
echo "         done"

echo ""
echo "[STEP 3] Scale payment-service to 2 instances..."
echo "         (Kafka will trigger rebalance <5s)"
read -p "Press ENTER to scale up to 2 instances..."
docker compose up -d --scale payment-service=2
sleep 6

echo ""
echo "[STEP 4] Consumer group after adding instance 2:"
docker exec kafka1 kafka-consumer-groups.sh \
  --bootstrap-server kafka1:29092 \
  --group payment-service --describe

echo ""
echo "[STEP 5] Scale to 3 instances (max beneficial = 3 partitions)..."
read -p "Press ENTER to scale to 3 instances..."
docker compose up -d --scale payment-service=3
sleep 6
docker exec kafka1 kafka-consumer-groups.sh \
  --bootstrap-server kafka1:29092 \
  --group payment-service --describe

echo ""
echo "[STEP 6] Scale to 4 instances (beyond partition count — 1 idle)..."
read -p "Press ENTER to scale to 4 instances..."
docker compose up -d --scale payment-service=4
sleep 6
docker exec kafka1 kafka-consumer-groups.sh \
  --bootstrap-server kafka1:29092 \
  --group payment-service --describe
echo ""
echo ">>> Notice: 4th consumer gets no partitions — idle. Shows partition ceiling."

echo ""
echo "[STEP 7] Scale back to 1..."
docker compose up -d --scale payment-service=1
echo "Done. Graceful scale-down complete."
