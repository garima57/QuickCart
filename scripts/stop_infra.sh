#!/usr/bin/env bash
set -euo pipefail

echo "Stopping QuickCart Python workers..."
pkill -9 -f "backend\.stream_worker" || true
pkill -9 -f "backend\.bronze_sink" || true
pkill -9 -f "backend\.simulator" || true
pkill -9 -f "backend\.order_service" || true
pkill -9 -f "uvicorn" || true

echo "Stopping Kafka brokers..."
pkill -9 -f "kafka\.Kafka" || true

echo "Stopping Redis..."
pkill -9 -f "redis-server.*6379" || true

sleep 1
echo "All QuickCart services stopped."
