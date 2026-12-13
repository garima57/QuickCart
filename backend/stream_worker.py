"""Scalable Stream ETL worker consuming Kafka streams into Redis + live Pub/Sub alerts."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import time
import uuid
from collections import defaultdict

import orjson
import redis
from confluent_kafka import Consumer, KafkaError, Producer

from backend.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    LOW_STOCK_THRESHOLD,
    REDIS_PUBSUB_CHANNEL,
    REDIS_URL,
    SLA_SECONDS,
    TOPIC_ALERTS,
    TOPIC_INVENTORY_EVENTS,
    TOPIC_ORDER_EVENTS,
    TOPIC_RIDER_LOCATIONS,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [stream-worker] %(message)s")
logger = logging.getLogger(__name__)

# Atomic Lua script to adjust stock without going negative and return new quantity
LUA_ADJUST_STOCK = """
local cur = tonumber(redis.call('HGET', KEYS[1], ARGV[1]) or '0')
local delta = tonumber(ARGV[2])
local nxt = cur + delta
if nxt < 0 then
  nxt = 0
end
redis.call('HSET', KEYS[1], ARGV[1], tostring(nxt))
return nxt
"""


class StreamETLWorker:
    """Consumes Kafka order, inventory, and rider streams and updates Redis hot state."""

    def __init__(
        self,
        worker_id: str | None = None,
        bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
        redis_url: str = REDIS_URL,
        group_id: str = "quickcart-stream-etl",
    ) -> None:
        self.worker_id = worker_id or f"worker-{os.getpid()}"
        self.running = True
        self.redis = redis.Redis.from_url(redis_url, decode_responses=True)
        self.adjust_stock_script = self.redis.register_script(LUA_ADJUST_STOCK)

        self.consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": "latest",
                "enable.auto.commit": False,
                "fetch.min.bytes": 1,
                "fetch.wait.max.ms": 20,
                "max.partition.fetch.bytes": 2 * 1024 * 1024,
                "session.timeout.ms": 10000,
                "heartbeat.interval.ms": 3000,
            }
        )
        self.alert_producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "1",
                "linger.ms": 5,
            }
        )
        self.consumer.subscribe(
            [TOPIC_ORDER_EVENTS, TOPIC_INVENTORY_EVENTS, TOPIC_RIDER_LOCATIONS]
        )
        self.processed_total = 0
        self.last_sla_check = 0.0
        self.last_lag_check = 0.0
        self.last_stat_ts = time.monotonic()
        self.window_count = 0
        self.write_window_count = 0
        self._low_stock_cd: dict[tuple[str, int], float] = {}

    def _emit_alert(self, alert: dict, pipe: redis.client.Pipeline) -> None:
        payload = orjson.dumps(alert)
        self.alert_producer.produce(TOPIC_ALERTS, key=alert.get("store_id", "SYS"), value=payload)
        pipe.lpush("alerts:live", payload.decode("utf-8"))
        pipe.ltrim("alerts:live", 0, 199)
        pipe.publish(
            REDIS_PUBSUB_CHANNEL,
            orjson.dumps({"type": "alert", "data": alert}).decode("utf-8"),
        )

    def _check_sla_breaches(self) -> None:
        now_ms = int(time.time() * 1000)
        try:
            sla_sec_raw = self.redis.hget("demo:state", "sla_seconds")
            sla_sec = int(sla_sec_raw) if sla_sec_raw else SLA_SECONDS
        except Exception:
            sla_sec = SLA_SECONDS
        cutoff_ms = now_ms - (sla_sec * 1000)

        overdue = self.redis.zrangebyscore("orders:active", "-inf", cutoff_ms, start=0, num=25)
        if not overdue:
            return

        pipe = self.redis.pipeline()
        for oid in overdue:
            if self.redis.sismember("orders:sla_alerted", oid):
                continue
            raw_order = self.redis.hget("orders:details", oid)
            store_id = "UNKNOWN"
            placed_ms = cutoff_ms
            if raw_order:
                info = json.loads(raw_order)
                store_id = info.get("store_id", "UNKNOWN")
                placed_ms = int(info.get("event_epoch_ms", cutoff_ms))
                info["sla_breached"] = True
                pipe.hset("orders:details", oid, json.dumps(info))
            pipe.sadd("orders:sla_alerted", oid)
            elapsed_sec = round((now_ms - placed_ms) / 1000.0, 1)
            alert = {
                "alert_id": f"SLA-{uuid.uuid4().hex[:8]}",
                "type": "sla_breach",
                "severity": "critical",
                "store_id": store_id,
                "order_id": oid,
                "message": f"Order {oid} at {store_id} breached {sla_sec}s SLA ({elapsed_sec}s elapsed)",
                "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "epoch_ms": now_ms,
            }
            self._emit_alert(alert, pipe)
        pipe.execute()
        self.alert_producer.poll(0)

    def _sample_consumer_lag(self) -> None:
        try:
            assigned = self.consumer.assignment()
            if not assigned:
                self.redis.hset("metrics:worker_lag", self.worker_id, "0")
                return
            committed = self.consumer.committed(assigned, timeout=2.0)
            total_lag = 0
            for tp in committed:
                if tp.offset < 0:
                    continue
                low, high = self.consumer.get_watermark_offsets(tp, timeout=1.0, cached=False)
                if high > tp.offset:
                    total_lag += high - tp.offset
            self.redis.hset("metrics:worker_lag", self.worker_id, str(total_lag))
        except Exception as exc:
            logger.warning("Consumer lag sample failed (%s)", type(exc).__name__)

    def process_batch(self, messages: list) -> int:
        """Process a micro-batch of Kafka messages atomically via Redis pipelining."""
        if not messages:
            return 0

        now_mono = time.monotonic()
        now_ms = int(time.time() * 1000)
        bucket_5m = (now_ms // 300_000) * 300_000
        pipe = self.redis.pipeline(transaction=False)
        latencies: list[int] = []
        inv_deltas: dict[tuple[str, int], tuple[int, str]] = {}
        order_push_events: list[dict] = []
        rider_updates: dict[str, dict] = {}
        funnel_deltas: dict[tuple[str, str], int] = defaultdict(int)
        funnel_rev: dict[str, float] = defaultdict(float)

        for msg in messages:
            topic = msg.topic()
            try:
                data = orjson.loads(msg.value())
            except Exception:
                continue

            ev_ms = int(data.get("event_epoch_ms", now_ms))
            lat_ms = max(0, now_ms - ev_ms)
            if len(latencies) < 60:
                latencies.append(lat_ms)

            if topic == TOPIC_ORDER_EVENTS:
                oid = data["order_id"]
                sid = data["store_id"]
                status = data.get("status", "placed")
                funnel_deltas[(sid, status)] += 1
                if status == "placed":
                    funnel_rev[sid] += float(data.get("cart_value", 0.0))
                    pipe.zadd("orders:active", {oid: ev_ms})
                elif status in ("delivered", "cancelled"):
                    pipe.zrem("orders:active", oid)

                pipe.hset("orders:details", oid, msg.value().decode("utf-8"))
                if len(order_push_events) < 8:
                    order_push_events.append(data)

            elif topic == TOPIC_INVENTORY_EVENTS:
                sid = data["store_id"]
                sku = int(data["sku"])
                qty_change = int(data["qty_change"])
                key = (sid, sku)
                prev_delta = inv_deltas[key][0] if key in inv_deltas else 0
                inv_deltas[key] = (prev_delta + qty_change, data.get("reason", "sale"))

            elif topic == TOPIC_RIDER_LOCATIONS:
                rider_updates[data["rider_id"]] = data

        # Pipeline all unique (store_id, sku) Lua stock adjustments in a single RTT
        inv_keys_ordered = list(inv_deltas.keys())
        if inv_keys_ordered:
            inv_pipe = self.redis.pipeline(transaction=False)
            for sid, sku in inv_keys_ordered:
                delta, _reason = inv_deltas[(sid, sku)]
                self.adjust_stock_script(keys=[f"inv:{sid}"], args=[str(sku), str(delta)], client=inv_pipe)
            new_qtys = inv_pipe.execute()

            low_stock_alerts: list[dict] = []
            for (sid, sku), new_qty_raw in zip(inv_keys_ordered, new_qtys):
                new_qty = int(new_qty_raw)
                delta, reason = inv_deltas[(sid, sku)]
                if new_qty <= LOW_STOCK_THRESHOLD and delta < 0:
                    cd_exp = self._low_stock_cd.get((sid, sku), 0.0)
                    if now_mono >= cd_exp:
                        self._low_stock_cd[(sid, sku)] = now_mono + 20.0
                        low_stock_alerts.append(
                            {
                                "alert_id": f"STK-{uuid.uuid4().hex[:8]}",
                                "type": "low_stock" if new_qty > 0 else "stockout",
                                "severity": "critical" if new_qty == 0 else "warning",
                                "store_id": sid,
                                "sku": sku,
                                "remaining_qty": new_qty,
                                "reason": reason,
                                "message": f"{'STOCKOUT' if new_qty == 0 else 'LOW STOCK'} at {sid}: SKU {sku} has {new_qty} left",
                                "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                "epoch_ms": now_ms,
                            }
                        )
            for al in low_stock_alerts[:20]:
                self._emit_alert(al, pipe)

        # Update 5-minute tumbling funnels per store
        for (sid, status), cnt in funnel_deltas.items():
            fkey = f"funnel:{sid}:{bucket_5m}"
            pipe.hincrby(fkey, status, cnt)
            pipe.expire(fkey, 3600)
        for sid, rev in funnel_rev.items():
            fkey = f"funnel:{sid}:{bucket_5m}"
            pipe.hincrbyfloat(fkey, "revenue", rev)

        # Update rider coordinates
        if rider_updates:
            for rid, upd in rider_updates.items():
                raw_state = self.redis.hget("riders:state", rid)
                current = json.loads(raw_state) if raw_state else {}
                merged = {**current, **upd}
                # GPS pings must not release or replace a rider reserved by checkout.
                if current.get("status") == "assigned":
                    merged["status"] = "assigned"
                    if current.get("assigned_order_id"):
                        merged["assigned_order_id"] = current["assigned_order_id"]
                rider_updates[rid] = merged
                pipe.hset("riders:state", rid, orjson.dumps(merged).decode("utf-8"))
                if merged.get("status") == "available":
                    pipe.sadd("riders:available", rid)
                else:
                    pipe.srem("riders:available", rid)

        if order_push_events:
            pipe.publish(
                REDIS_PUBSUB_CHANNEL,
                orjson.dumps({"type": "orders_batch", "data": order_push_events}).decode("utf-8"),
            )
        if rider_updates:
            pipe.publish(
                REDIS_PUBSUB_CHANNEL,
                orjson.dumps({"type": "riders_batch", "data": list(rider_updates.values())[:10]}).decode("utf-8"),
            )

        count = len(messages)
        pipe.incrby("metrics:consumed_total", count)
        if latencies:
            pipe.lpush("metrics:e2e_latencies", *[str(x) for x in latencies[:30]])
            pipe.ltrim("metrics:e2e_latencies", 0, 499)
        pipe.hset("metrics:worker_heartbeats", self.worker_id, str(now_ms))
        estimated_write_ops = len(pipe.command_stack) + len(inv_keys_ordered)
        pipe.execute()
        self.write_window_count += estimated_write_ops
        self.redis.incrby("metrics:hot_writes_total", estimated_write_ops)
        self.alert_producer.poll(0)
        return count

    def run(self) -> None:
        """Main consume-process-commit loop."""

        def _stop(_sig, _frame):
            self.running = False

        signal.signal(signal.SIGINT, _stop)
        signal.signal(signal.SIGTERM, _stop)

        logger.info("Stream worker %s started", self.worker_id)
        try:
            while self.running:
                msgs = self.consumer.consume(num_messages=2000, timeout=0.04)
                valid_msgs = []
                for m in msgs:
                    if m is None:
                        continue
                    if m.error():
                        if m.error().code() != KafkaError._PARTITION_EOF:
                            logger.warning("Kafka error: %s", m.error())
                        continue
                    valid_msgs.append(m)

                if valid_msgs:
                    processed = self.process_batch(valid_msgs)
                    self.consumer.commit(asynchronous=True)
                    self.processed_total += processed
                    self.window_count += processed

                now = time.monotonic()
                if now - self.last_sla_check >= 1.0:
                    self._check_sla_breaches()
                    self.last_sla_check = now

                if now - self.last_lag_check >= 2.0:
                    self._sample_consumer_lag()
                    self.last_lag_check = now

                if now - self.last_stat_ts >= 1.0:
                    eps = self.window_count / (now - self.last_stat_ts)
                    try:
                        self.redis.hset("metrics:worker_eps", self.worker_id, f"{eps:.1f}")
                        write_eps = self.write_window_count / (now - self.last_stat_ts)
                        self.redis.hset("metrics:worker_hot_writes_eps", self.worker_id, f"{write_eps:.1f}")
                        self.redis.hset(
                            "metrics:worker_heartbeats",
                            self.worker_id,
                            str(int(time.time() * 1000)),
                        )
                    except Exception:
                        pass
                    self.window_count = 0
                    self.write_window_count = 0
                    self.last_stat_ts = now
        finally:
            try:
                self.consumer.commit(asynchronous=False)
            except Exception:
                pass
            self.consumer.close()
            self.alert_producer.flush(5)
            logger.info("Stream worker %s stopped cleanly (processed=%d)", self.worker_id, self.processed_total)


def main() -> None:
    parser = argparse.ArgumentParser(description="QuickCart Stream ETL worker")
    parser.add_argument("--worker-id", default=None, help="Worker identifier")
    args = parser.parse_args()
    worker = StreamETLWorker(worker_id=args.worker_id)
    worker.run()


if __name__ == "__main__":
    main()
