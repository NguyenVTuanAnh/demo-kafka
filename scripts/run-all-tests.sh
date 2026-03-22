#!/usr/bin/env bash
# =================================================================
# RUN-ALL-TESTS.sh - Execute all TC test cases sequentially
# Usage: bash run-all-tests.sh
# NOTE: Ensure docker compose is up before running.
# =================================================================

SCRIPTS_DIR="$(cd "$(dirname "$0")" && pwd)"

echo "=============================================="
echo "KAFKA vs REST/RPC - Full Test Suite"
echo "=============================================="
echo "Infrastructure:"
echo "  Kafka-UI  : http://localhost:8888"
echo "  Grafana   : http://localhost:3000 (admin/admin)"
echo "  Prometheus: http://localhost:9090"
echo ""

wait_for_service() {
  local url=$1
  local name=$2
  echo "Waiting for $name..."
  for i in $(seq 1 30); do
    if curl -s "$url" > /dev/null 2>&1; then
      echo "  $name is ready!"
      return 0
    fi
    sleep 2
  done
  echo "  WARNING: $name not responding after 60s"
  return 1
}

echo "[PRE-CHECK] Verifying all services are up..."
wait_for_service "http://localhost:8001/api/test/status" "order-service (8001)"
wait_for_service "http://localhost:8002/api/test/stats" "inventory-service (8002)"
wait_for_service "http://localhost:8003/api/test/stats" "notification-service (8003)"
wait_for_service "http://localhost:8004/api/test/stats" "payment-service (8004)"
wait_for_service "http://localhost:8005/api/test/stats" "fraud-detection-service (8005)"
wait_for_service "http://localhost:8006/api/test/stats" "analytics-service (8006)"

echo ""
echo "=============================================="
echo "Starting tests..."
echo "=============================================="

run_tc() {
  local tc=$1
  local script=$2
  local args="${@:3}"
  echo ""
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  echo "  $tc"
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  bash "$SCRIPTS_DIR/$script" $args
  echo ""
  read -p "Press ENTER to continue to next TC (or Ctrl+C to stop)..."
}

run_tc "TC1 - Throughput"          tc1-throughput.sh 10000 -1
run_tc "TC6 - Fan-out"             tc6-fanout.sh 500
run_tc "TC7 - Backpressure"        tc7-backpressure.sh
run_tc "TC9 - Multi Consumer Group" tc9-multi-group.sh 500
run_tc "TC3 - Fault Tolerance"     tc3-fault-tolerance.sh
run_tc "TC8 - Exactly-once"        tc8-exactly-once.sh
run_tc "TC4 - Event Replay"        tc4-event-replay.sh

echo ""
echo "=============================================="
echo "All tests complete!"
echo ""
echo "LIVE COMMANDS FOR DEMO:"
echo ""
echo "Monitor consumer lag (all groups):"
echo "  docker exec kafka1 kafka-consumer-groups.sh \\"
echo "    --bootstrap-server kafka1:29092 --describe --all-groups"
echo ""
echo "List topics:"
echo "  docker exec kafka1 kafka-topics.sh \\"
echo "    --bootstrap-server kafka1:29092 --list"
echo ""
echo "TC2 Horizontal Scaling (interactive):"
echo "  bash $SCRIPTS_DIR/tc2-scaling.sh"
echo "=============================================="
