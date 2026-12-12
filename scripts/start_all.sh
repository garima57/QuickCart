#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
export PYTHONPATH="$ROOT_DIR"
PY="$HOME/pyspark-env/bin/python"
RUNTIME_DIR="$HOME/quickcart_runtime"
mkdir -p "$RUNTIME_DIR/logs"

echo "=== [1/6] Starting Redis & 3-Broker Kafka KRaft ==="
./scripts/setup_infra.sh

echo "=== [2/6] Creating Kafka Topics (6 partitions, RF=3, min.isr=2) ==="
"$PY" -m backend.kafka_admin

echo "=== [3/6] Bootstrapping Redis + Loading Basket Rules & 4h Demand Forecast ==="
"$PY" -m backend.bootstrap_redis
"$PY" -c "
import json, redis
from backend.config import MODELS_DIR, REDIS_URL
r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
rules = json.loads((MODELS_DIR / 'basket_rules.json').read_text())
pipe = r.pipeline()
pipe.delete('recs:sku')
for k, v in rules.items():
    pipe.hset('recs:sku', k, json.dumps(v))
pipe.execute()
print('Loaded basket rules into Redis:', len(rules))
"
"$PY" -m backend.batch_forecast

echo "=== [4/6] Starting 2 Stream ETL Workers + Bronze Sink ==="
pkill -f "backend\.stream_worker" || true
pkill -f "backend\.bronze_sink" || true
pkill -f "backend\.simulator" || true
pkill -f "uvicorn backend\.order_service" || true
sleep 0.5

nohup "$PY" -m backend.stream_worker --worker-id worker-1 > "$RUNTIME_DIR/logs/worker-1.log" 2>&1 &
nohup "$PY" -m backend.stream_worker --worker-id worker-2 > "$RUNTIME_DIR/logs/worker-2.log" 2>&1 &
nohup "$PY" -m backend.stream_worker --worker-id worker-3 > "$RUNTIME_DIR/logs/worker-3.log" 2>&1 &
nohup "$PY" -m backend.bronze_sink > "$RUNTIME_DIR/logs/bronze-sink.log" 2>&1 &

echo "=== [5/6] Starting Live Simulator (40 eps baseline) ==="
nohup "$PY" -m backend.simulator --rate 40 > "$RUNTIME_DIR/logs/simulator.log" 2>&1 &

echo "=== [6/6] Starting FastAPI + WebSocket Server on http://0.0.0.0:8000 ==="
exec "$PY" -m uvicorn backend.order_service:app --host 0.0.0.0 --port 8000 --log-level warning
