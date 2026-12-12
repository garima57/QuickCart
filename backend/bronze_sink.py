"""Bronze layer sink: seeds 60-day raw CSVs to Bronze Parquet and streams Kafka events into Bronze."""

from __future__ import annotations

import argparse
import logging
import signal
import time
import uuid
from datetime import datetime, timezone

import orjson
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError

from backend.config import (
    BRONZE_DIR,
    KAFKA_BOOTSTRAP_SERVERS,
    RAW_DIR,
    TOPIC_INVENTORY_EVENTS,
    TOPIC_ORDER_EVENTS,
    TOPIC_RIDER_LOCATIONS,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [bronze-sink] %(message)s")
logger = logging.getLogger(__name__)


def seed_bronze_from_raw() -> dict[str, int]:
    """Convert raw CSV historical datasets into Bronze Parquet files (idempotent)."""
    counts: dict[str, int] = {}
    mappings = [
        ("order_event.csv", "order_events"),
        ("order_items.csv", "order_items"),
        ("inventory_event.csv", "inventory_events"),
        ("rider_location.csv", "rider_locations"),
        ("stores_reference.csv", "stores_reference"),
        ("product_catalogue.csv", "product_catalogue"),
        ("weather_daily.csv", "weather_daily"),
        ("festival_calendar.csv", "festival_calendar"),
        ("aisles.csv", "aisles"),
        ("departments.csv", "departments"),
    ]
    for csv_name, table_name in mappings:
        target_dir = BRONZE_DIR / table_name
        target_dir.mkdir(parents=True, exist_ok=True)
        seed_file = target_dir / "seed_history.parquet"
        df = pd.read_csv(RAW_DIR / csv_name)
        table = pa.Table.from_pandas(df, preserve_index=False)
        pq.write_table(table, seed_file, compression="snappy")
        counts[table_name] = len(df)
    logger.info("Seeded Bronze Parquet tables: %s", counts)
    return counts


class BronzeKafkaSink:
    """Consumes Kafka streams and flushes micro-batched Parquet files into Bronze."""

    def __init__(self, bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS) -> None:
        self.running = True
        self.consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": "quickcart-bronze-sink",
                "auto.offset.reset": "latest",
                "enable.auto.commit": False,
            }
        )
        self.consumer.subscribe(
            [TOPIC_ORDER_EVENTS, TOPIC_INVENTORY_EVENTS, TOPIC_RIDER_LOCATIONS]
        )
        self.buffers: dict[str, list[dict]] = {
            TOPIC_ORDER_EVENTS: [],
            TOPIC_INVENTORY_EVENTS: [],
            TOPIC_RIDER_LOCATIONS: [],
        }

    def flush(self) -> int:
        written = 0
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        for topic, rows in self.buffers.items():
            if not rows:
                continue
            out_dir = BRONZE_DIR / topic / f"date={today}"
            out_dir.mkdir(parents=True, exist_ok=True)
            norm_rows = []
            for r in rows:
                row_copy = dict(r)
                if "items" in row_copy and not isinstance(row_copy["items"], str):
                    row_copy["items"] = orjson.dumps(row_copy["items"]).decode("utf-8")
                norm_rows.append(row_copy)
            df = pd.DataFrame(norm_rows)
            out_path = out_dir / f"part-{int(time.time()*1000)}-{uuid.uuid4().hex[:6]}.parquet"
            pq.write_table(pa.Table.from_pandas(df, preserve_index=False), out_path, compression="snappy")
            written += len(rows)
            rows.clear()
        return written

    def run(self, flush_interval_sec: float = 5.0) -> None:
        def _stop(_sig, _frame):
            self.running = False

        signal.signal(signal.SIGINT, _stop)
        signal.signal(signal.SIGTERM, _stop)

        last_flush = time.monotonic()
        logger.info("Bronze Kafka sink started")
        try:
            while self.running:
                msgs = self.consumer.consume(num_messages=500, timeout=0.2)
                for m in msgs:
                    if m is None or m.error():
                        continue
                    try:
                        self.buffers[m.topic()].append(orjson.loads(m.value()))
                    except Exception:
                        continue

                now = time.monotonic()
                total_buf = sum(len(v) for v in self.buffers.values())
                if total_buf >= 2000 or (total_buf > 0 and now - last_flush >= flush_interval_sec):
                    w = self.flush()
                    self.consumer.commit(asynchronous=True)
                    logger.info("Flushed %d events to Bronze Parquet", w)
                    last_flush = now
        finally:
            self.flush()
            try:
                self.consumer.commit(asynchronous=False)
            except Exception:
                pass
            self.consumer.close()
            logger.info("Bronze Kafka sink stopped")


def main() -> None:
    parser = argparse.ArgumentParser(description="QuickCart Bronze Parquet sink")
    parser.add_argument("--seed-only", action="store_true", help="Seed Bronze from raw/ CSVs and exit")
    args = parser.parse_args()
    seed_bronze_from_raw()
    if not args.seed_only:
        BronzeKafkaSink().run()


if __name__ == "__main__":
    main()
