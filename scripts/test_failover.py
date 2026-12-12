"""Chaos & Failover verification: kills 1 Kafka broker + 1 Stream Worker live and asserts ZERO data loss."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import time
import uuid

import orjson
import redis
from confluent_kafka import Producer

from backend.config import KAFKA_BOOTSTRAP_SERVERS, REDIS_URL, TOPIC_ORDER_EVENTS


def _find_pids(pattern: str) -> list[int]:
    out = subprocess.run(["pgrep", "-f", pattern], capture_output=True, text=True)
    if out.returncode != 0:
        return []
    return [int(line.strip()) for line in out.stdout.splitlines() if line.strip().isdigit()]


def run_failover_test() -> dict:
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "acks": "all",
            "enable.idempotence": True,
            "retries": 15,
            "retry.backoff.ms": 150,
        }
    )

    test_tag = uuid.uuid4().hex[:6].upper()
    tracked_ids: list[str] = []
    delivery_failures = 0

    def _cb(err, _msg):
        nonlocal delivery_failures
        if err is not None:
            delivery_failures += 1

    def _produce_batch(count: int, phase: str) -> None:
        now_ms = int(time.time() * 1000)
        for i in range(count):
            oid = f"CHAOS-{test_tag}-{phase}-{i}"
            tracked_ids.append(oid)
            ev = {
                "order_id": oid,
                "customer_id": "CUST-CHAOS",
                "store_id": f"STORE{(i % 20) + 1:02d}",
                "items": [{"sku": 1, "qty": 1}],
                "cart_value": 42.0,
                "lat": 19.077,
                "lon": 72.998,
                "status": "placed",
                "timestamp": "2026-12-12T19:00:00Z",
                "event_epoch_ms": now_ms,
            }
            producer.produce(TOPIC_ORDER_EVENTS, key=ev["store_id"], value=orjson.dumps(ev), callback=_cb)
        producer.flush(15)

    print("Phase 1: Producing 100 tracked orders before chaos...")
    _produce_batch(100, "PRE")

    # Kill Kafka Broker 3 live
    broker3_pids = _find_pids("server-3\\.properties")
    print(f"Phase 2: Killing Kafka Broker-3 (PIDs={broker3_pids})...")
    for pid in broker3_pids:
        os.kill(pid, signal.SIGKILL)
    time.sleep(1.5)

    # Produce 100 orders while Broker-3 is down (2 of 3 brokers remain -> ISR=2 met!)
    print("Phase 3: Producing 100 tracked orders with Broker-3 DEAD...")
    _produce_batch(100, "NOBROKER3")

    # Kill Stream Worker-2 live
    worker2_pids = _find_pids("worker-id worker-2")
    print(f"Phase 4: Killing Stream Worker-2 (PIDs={worker2_pids})...")
    for pid in worker2_pids:
        os.kill(pid, signal.SIGKILL)
    time.sleep(2.0)

    # Produce 100 orders while Broker-3 AND Worker-2 are down
    print("Phase 5: Producing 100 tracked orders during Consumer Group rebalance...")
    _produce_batch(100, "NOWORKER2")

    # Wait up to 20s for surviving worker-1 to consume all 300 tracked orders
    deadline = time.monotonic() + 20.0
    found = 0
    while time.monotonic() < deadline:
        vals = r.hmget("orders:details", tracked_ids)
        found = sum(1 for v in vals if v is not None)
        if found == len(tracked_ids):
            break
        time.sleep(0.5)

    lost = len(tracked_ids) - found
    report = {
        "total_sent": len(tracked_ids),
        "total_persisted_in_redis": found,
        "lost_events": lost,
        "producer_delivery_failures": delivery_failures,
        "broker_3_killed": len(broker3_pids) > 0,
        "worker_2_killed": len(worker2_pids) > 0,
        "zero_data_loss": (lost == 0 and delivery_failures == 0),
    }
    print(json.dumps(report, indent=2))
    assert report["zero_data_loss"], f"Data loss detected: {report}"
    return report


if __name__ == "__main__":
    run_failover_test()
