"""Central configuration for QuickCart real-time and batch pipelines."""

from __future__ import annotations

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = Path(os.getenv("QUICKCART_RAW_DIR", str(BASE_DIR / "raw")))
DATA_DIR = Path(os.getenv("QUICKCART_DATA_DIR", str(BASE_DIR / "data")))
LAKEHOUSE_DIR = DATA_DIR / "lakehouse"
BRONZE_DIR = LAKEHOUSE_DIR / "bronze"
SILVER_DIR = LAKEHOUSE_DIR / "silver"
GOLD_DIR = LAKEHOUSE_DIR / "gold"
MODELS_DIR = Path(os.getenv("QUICKCART_MODELS_DIR", str(BASE_DIR / "models")))

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094"
)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

TOPIC_ORDER_EVENTS = "order_events"
TOPIC_INVENTORY_EVENTS = "inventory_events"
TOPIC_RIDER_LOCATIONS = "rider_locations"
TOPIC_ALERTS = "alerts"

ALL_TOPICS = [
    TOPIC_ORDER_EVENTS,
    TOPIC_INVENTORY_EVENTS,
    TOPIC_RIDER_LOCATIONS,
    TOPIC_ALERTS,
]

TOPIC_PARTITIONS = int(os.getenv("KAFKA_TOPIC_PARTITIONS", "6"))
TOPIC_REPLICATION_FACTOR = int(os.getenv("KAFKA_REPLICATION_FACTOR", "3"))
TOPIC_MIN_INSYNC_REPLICAS = int(os.getenv("KAFKA_MIN_ISR", "2"))

LOW_STOCK_THRESHOLD = int(os.getenv("LOW_STOCK_THRESHOLD", "5"))
SLA_SECONDS = int(os.getenv("SLA_SECONDS", "600"))
H3_RESOLUTION = int(os.getenv("H3_RESOLUTION", "8"))

REDIS_PUBSUB_CHANNEL = "quickcart:live"

for _d in (DATA_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR, MODELS_DIR):
    _d.mkdir(parents=True, exist_ok=True)
