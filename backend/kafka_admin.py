"""Ensure QuickCart Kafka topics exist with 6 partitions, RF=3, min.insync.replicas=2."""

from __future__ import annotations

import logging
from confluent_kafka.admin import AdminClient, NewTopic

from backend.config import (
    ALL_TOPICS,
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_MIN_INSYNC_REPLICAS,
    TOPIC_PARTITIONS,
    TOPIC_REPLICATION_FACTOR,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [kafka-admin] %(message)s")
logger = logging.getLogger(__name__)


def ensure_topics(
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    partitions: int = TOPIC_PARTITIONS,
    replication_factor: int = TOPIC_REPLICATION_FACTOR,
    min_isr: int = TOPIC_MIN_INSYNC_REPLICAS,
) -> dict[str, dict]:
    """Create all required QuickCart topics idempotently and return cluster metadata."""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    meta = admin.list_topics(timeout=10)
    broker_count = len(meta.brokers)
    rf = min(replication_factor, max(1, broker_count))
    isr = min(min_isr, rf)

    existing = set(meta.topics.keys())
    to_create = [
        NewTopic(
            topic=t,
            num_partitions=partitions,
            replication_factor=rf,
            config={
                "min.insync.replicas": str(isr),
                "retention.ms": str(24 * 3600 * 1000),
            },
        )
        for t in ALL_TOPICS
        if t not in existing
    ]

    if to_create:
        futures = admin.create_topics(to_create)
        for topic, fut in futures.items():
            try:
                fut.result(timeout=15)
                logger.info("Created topic %s (partitions=%d, rf=%d, min.isr=%d)", topic, partitions, rf, isr)
            except Exception as exc:
                if "TOPIC_ALREADY_EXISTS" not in str(exc):
                    raise

    meta_after = admin.list_topics(timeout=10)
    summary = {
        "brokers": [{"id": b.id, "host": b.host, "port": b.port} for b in meta_after.brokers.values()],
        "topics": {
            t: len(meta_after.topics[t].partitions)
            for t in ALL_TOPICS
            if t in meta_after.topics
        },
    }
    logger.info("Cluster summary: %s", summary)
    return summary


if __name__ == "__main__":
    ensure_topics()
