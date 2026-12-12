#!/usr/bin/env bash
set -euo pipefail

RUNTIME_DIR="$HOME/quickcart_runtime"
KAFKA_DIR="$HOME/kafka"
REDIS_BIN="$HOME/opt/redis/usr/bin/redis-server"
REDIS_LIB="$HOME/opt/redis/usr/lib/x86_64-linux-gnu"

mkdir -p "$RUNTIME_DIR/redis" "$RUNTIME_DIR/kafka/config" "$RUNTIME_DIR/logs"

echo "[1/3] Starting Redis 8.0.5 on 127.0.0.1:6379..."
if pgrep -f "redis-server.*6379" >/dev/null 2>&1; then
  echo "  Redis already running."
else
  LD_LIBRARY_PATH="$REDIS_LIB:${LD_LIBRARY_PATH:-}" "$REDIS_BIN" \
    --port 6379 \
    --bind 127.0.0.1 \
    --dir "$RUNTIME_DIR/redis" \
    --save "" \
    --appendonly no \
    --daemonize yes \
    --logfile "$RUNTIME_DIR/logs/redis.log"
  echo "  Redis started."
fi

CLUSTER_ID_FILE="$RUNTIME_DIR/kafka/cluster.id"
if [ ! -f "$CLUSTER_ID_FILE" ]; then
  "$KAFKA_DIR/bin/kafka-storage.sh" random-uuid > "$CLUSTER_ID_FILE"
fi
CLUSTER_ID=$(cat "$CLUSTER_ID_FILE" | tr -d '\r\n')

write_broker_props() {
  local NODE_ID=$1
  local BROKER_PORT=$2
  local CTRL_PORT=$3
  local LOG_DIR="$RUNTIME_DIR/kafka/logs-$NODE_ID"
  local PROP_FILE="$RUNTIME_DIR/kafka/config/server-$NODE_ID.properties"
  mkdir -p "$LOG_DIR"
  cat > "$PROP_FILE" <<EOF
process.roles=broker,controller
node.id=$NODE_ID
controller.quorum.voters=1@localhost:9095,2@localhost:9096,3@localhost:9097
listeners=PLAINTEXT://:$BROKER_PORT,CONTROLLER://:$CTRL_PORT
inter.broker.listener.name=PLAINTEXT
advertised.listeners=PLAINTEXT://localhost:$BROKER_PORT,CONTROLLER://localhost:$CTRL_PORT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
num.network.threads=3
num.io.threads=8
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
log.dirs=$LOG_DIR
num.partitions=6
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
log.retention.hours=24
log.segment.bytes=268435456
EOF
  if [ ! -f "$LOG_DIR/meta.properties" ]; then
    "$KAFKA_DIR/bin/kafka-storage.sh" format -t "$CLUSTER_ID" -c "$PROP_FILE"
  fi
}

echo "[2/3] Configuring 3-broker Kafka KRaft cluster..."
write_broker_props 1 9092 9095
write_broker_props 2 9093 9096
write_broker_props 3 9094 9097

start_broker() {
  local NODE_ID=$1
  local PROP_FILE="$RUNTIME_DIR/kafka/config/server-$NODE_ID.properties"
  if pgrep -f "kafka\.Kafka.*server-$NODE_ID\.properties" >/dev/null 2>&1; then
    echo "  Kafka broker-$NODE_ID already running."
  else
    KAFKA_HEAP_OPTS="-Xmx512M -Xms256M" nohup "$KAFKA_DIR/bin/kafka-server-start.sh" "$PROP_FILE" \
      > "$RUNTIME_DIR/logs/kafka-broker-$NODE_ID.log" 2>&1 &
    echo $! > "$RUNTIME_DIR/kafka/broker-$NODE_ID.pid"
    echo "  Kafka broker-$NODE_ID started (PID $!)."
  fi
}

echo "[3/3] Starting Kafka brokers 1, 2, 3..."
start_broker 1
start_broker 2
start_broker 3

echo "Waiting for Kafka brokers to become ready..."
for i in $(seq 1 30); do
  if "$KAFKA_DIR/bin/kafka-broker-api-versions.sh" --bootstrap-server localhost:9092 >/dev/null 2>&1 && \
     "$KAFKA_DIR/bin/kafka-broker-api-versions.sh" --bootstrap-server localhost:9093 >/dev/null 2>&1 && \
     "$KAFKA_DIR/bin/kafka-broker-api-versions.sh" --bootstrap-server localhost:9094 >/dev/null 2>&1; then
    echo "All 3 Kafka brokers + Redis are UP and READY."
    exit 0
  fi
  sleep 1
done
echo "Warning: timed out waiting for all 3 brokers; check $RUNTIME_DIR/logs/"
exit 1
