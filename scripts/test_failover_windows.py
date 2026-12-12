"""Windows-native Kafka broker failover check for the QuickCart Compose stack."""
from __future__ import annotations

import json
import subprocess
import time
import uuid
from datetime import datetime, timezone

import orjson
import redis
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient

from backend.config import KAFKA_BOOTSTRAP_SERVERS, REDIS_URL, TOPIC_ORDER_EVENTS
from backend.geo import latlon_to_h3


def _wait_brokers(expected: int, timeout: int = 60) -> bool:
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if len(admin.list_topics(timeout=5).brokers) >= expected:
                return True
        except Exception:
            pass
        time.sleep(2)
    return False


def run_failover_check(batch_size: int = 100) -> dict:
    redis_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    redis_client.ping()
    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True,
        "retries": 20,
        "retry.backoff.ms": 250,
        "delivery.timeout.ms": 30000,
    })
    tag = uuid.uuid4().hex[:8].upper()
    sent_ids: list[str] = []
    failed = 0

    def on_delivery(err, _msg):
        nonlocal failed
        if err is not None:
            failed += 1

    stores = [json.loads(value) for value in redis_client.hvals("stores:meta")]
    if len(stores) != 20:
        raise RuntimeError("Redis is not bootstrapped with the 20 QuickCart stores")

    def produce_batch(phase: str) -> None:
        now = datetime.now(timezone.utc)
        epoch_ms = int(now.timestamp() * 1000)
        for idx in range(batch_size):
            store = stores[idx % len(stores)]
            oid = f"FAILOVER-{tag}-{phase}-{idx:04d}"
            event = {
                "order_id": oid,
                "customer_id": "CUST-FAILOVER-CHECK",
                "customer_name": "Failover Check",
                "store_id": store["store_id"],
                "items": [],
                "cart_value": 0.0,
                "lat": store["lat"],
                "lon": store["lon"],
                "h3_index": latlon_to_h3(store["lat"], store["lon"]),
                "status": "delivered",
                "timestamp": now.isoformat(),
                "event_epoch_ms": epoch_ms,
                "weather_flag": 0,
                "festival_flag": 0,
            }
            sent_ids.append(oid)
            producer.produce(TOPIC_ORDER_EVENTS, key=store["store_id"], value=orjson.dumps(event), callback=on_delivery)
        producer.flush(35)

    stopped = False
    try:
        if not _wait_brokers(3):
            raise RuntimeError("All three Kafka brokers must be healthy before this check")
        produce_batch("BEFORE")
        subprocess.run(["docker", "compose", "stop", "kafka3"], check=True, timeout=45)
        stopped = True
        if not _wait_brokers(2):
            raise RuntimeError("Kafka did not retain its two-broker quorum")
        produce_batch("DURING")
    finally:
        if stopped:
            subprocess.run(["docker", "compose", "up", "-d", "kafka3"], check=False, timeout=90)
            if not _wait_brokers(3):
                raise RuntimeError("Kafka broker 3 did not return to the cluster")
    produce_batch("AFTER")

    deadline = time.monotonic() + 60
    persisted = 0
    while time.monotonic() < deadline:
        values = redis_client.hmget("orders:details", sent_ids)
        persisted = sum(value is not None for value in values)
        if persisted == len(sent_ids):
            break
        time.sleep(1)

    report = {
        "broker_3_stopped_and_rejoined": stopped,
        "brokers_after_recovery": len(AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS}).list_topics(timeout=10).brokers),
        "events_sent": len(sent_ids),
        "events_persisted_to_redis": persisted,
        "lost_events": len(sent_ids) - persisted,
        "producer_delivery_failures": failed,
        "zero_data_loss": persisted == len(sent_ids) and failed == 0,
    }
    print(json.dumps(report, indent=2))
    if not report["zero_data_loss"]:
        raise RuntimeError(f"Broker failover check did not pass: {report}")
    return report


if __name__ == "__main__":
    run_failover_check()
