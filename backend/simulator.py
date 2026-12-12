"""Live QuickCart event simulator (Faker + raw-calibrated demand + 7 PM Rain Demo + 5k+ eps mode)."""

from __future__ import annotations

import argparse
import csv
import json
import logging
import random
import signal
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone

import orjson
import redis
from confluent_kafka import Producer
from faker import Faker

from backend.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    RAW_DIR,
    REDIS_URL,
    TOPIC_INVENTORY_EVENTS,
    TOPIC_ORDER_EVENTS,
    TOPIC_RIDER_LOCATIONS,
)
from backend.geo import NAVI_MUMBAI_BOUNDS, NAVI_MUMBAI_HOTSPOTS, latlon_to_h3

logging.basicConfig(level=logging.INFO, format="%(asctime)s [simulator] %(message)s")
logger = logging.getLogger(__name__)


class QuickCartSimulator:
    """Produces order_event, inventory_event, and rider_location streams into Kafka."""

    def __init__(
        self,
        bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
        redis_url: str = REDIS_URL,
        target_eps: int = 30,
    ) -> None:
        self.faker = Faker("en_IN")
        self.redis = redis.Redis.from_url(redis_url, decode_responses=True)
        self.target_eps = target_eps
        self.running = True
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 10,
                "retry.backoff.ms": 100,
                "linger.ms": 5,
                "batch.size": 65536,
                "compression.type": "lz4",
                "queue.buffering.max.messages": 200000,
            }
        )
        self._load_reference_data()
        self.active_orders: list[dict] = []
        self.produced_count = 0
        self.delivery_errors = 0

    def _load_reference_data(self) -> None:
        self.stores: list[dict] = []
        with open(RAW_DIR / "stores_reference.csv", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                self.stores.append(
                    {
                        "store_id": row["store_id"],
                        "lat": float(row["lat"]),
                        "lon": float(row["lon"]),
                        "capacity": int(row["capacity"]),
                    }
                )
        self.store_map = {s["store_id"]: s for s in self.stores}

        self.products: list[dict] = []
        self.rain_skus: list[dict] = []
        with open(RAW_DIR / "product_catalogue.csv", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                p = {
                    "sku": int(row["sku"]),
                    "product_name": row["product_name"],
                    "aisle": row["aisle"],
                    "department": row["department"],
                    "unit_price": float(row["unit_price_est"]),
                }
                self.products.append(p)
                text = f"{p['product_name']} {p['aisle']} {p['department']}".lower()
                if any(
                    k in text
                    for k in ("tea", "chai", "snack", "bread", "bakery", "cookie", "chip", "cracker")
                ):
                    self.rain_skus.append(p)
        self.product_map = {p["sku"]: p for p in self.products}

        # Sample real basket patterns from order_items.csv
        baskets: dict[str, list[int]] = defaultdict(list)
        with open(RAW_DIR / "order_items.csv", encoding="utf-8") as f:
            for i, row in enumerate(csv.DictReader(f)):
                sku = int(row["sku"])
                if sku in self.product_map:
                    baskets[row["order_id"]].append(sku)
                if i >= 40000:
                    break
        self.sample_baskets = [b for b in baskets.values() if 1 <= len(b) <= 6][:3000]

        self.riders: list[dict] = []
        seen_riders = set()
        with open(RAW_DIR / "rider_location.csv", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                rid = row["rider_id"]
                if rid not in seen_riders:
                    seen_riders.add(rid)
                    self.riders.append({"rider_id": rid, "speed_kmph": float(row["speed_kmph"]) or 24.0})
        self.riders.sort(key=lambda rider: rider["rider_id"])
        for idx, rider in enumerate(self.riders):
            home = self.stores[idx % len(self.stores)]
            rider["home_lat"], rider["home_lon"] = home["lat"], home["lon"]
            rider["lat"] = home["lat"] + ((idx % 5) - 2) * 0.00045
            rider["lon"] = home["lon"] + ((idx % 7) - 3) * 0.0004
            rider["status"] = "available"

        self.riders.sort(key=lambda rider: rider["rider_id"])
        for idx, rider in enumerate(self.riders):
            home = self.stores[idx % len(self.stores)]
            rider["home_lat"], rider["home_lon"] = home["lat"], home["lon"]
            rider["lat"] = home["lat"] + ((idx % 5) - 2) * 0.00045
            rider["lon"] = home["lon"] + ((idx % 7) - 3) * 0.0004
            rider["status"] = "available"

        # Pre-generate a pool of Faker customers so 5k+ eps never bottlenecks on Faker string gen
        self.customer_pool = []
        for i in range(500):
            anchor_lat, anchor_lon = random.choice(NAVI_MUMBAI_HOTSPOTS)
            self.customer_pool.append({
                "customer_id": f"CUST{1000 + i}",
                "customer_name": self.faker.name(),
                "lat": round(max(NAVI_MUMBAI_BOUNDS["min_lat"], min(NAVI_MUMBAI_BOUNDS["max_lat"], anchor_lat + random.gauss(0, 0.004))), 6),
                "lon": round(max(NAVI_MUMBAI_BOUNDS["min_lon"], min(NAVI_MUMBAI_BOUNDS["max_lon"], anchor_lon + random.gauss(0, 0.004))), 6),
            })
        for c in self.customer_pool:
            c["h3_index"] = latlon_to_h3(c["lat"], c["lon"])

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.delivery_errors += 1

    def _read_demo_state(self) -> dict:
        try:
            raw = self.redis.hgetall("demo:state")
            ctrl = self.redis.hgetall("sim:control")
            rain_mode = raw.get("rain_mode", "0") == "1"
            target_stores = json.loads(raw.get("target_stores", '["STORE01","STORE02"]'))
            eps = int(ctrl.get("rate_eps", self.target_eps))
            paused = ctrl.get("paused", "0") == "1"
            return {
                "rain_mode": rain_mode,
                "rainfall_mm": float(raw.get("rainfall_mm", "24.5" if rain_mode else "0.4")),
                "weather_condition": raw.get("weather_condition", "heavy_rain" if rain_mode else "clear"),
                "festival_flag": int(raw.get("festival_flag", "0")),
                "target_stores": target_stores,
                "rate_eps": max(1, eps),
                "paused": paused,
            }
        except Exception:
            return {
                "rain_mode": False,
                "rainfall_mm": 0.4,
                "weather_condition": "clear",
                "festival_flag": 0,
                "target_stores": ["STORE01", "STORE02"],
                "rate_eps": self.target_eps,
                "paused": False,
            }

    def emit_batch(self, batch_size: int, demo_state: dict) -> int:
        """Emit a mixed batch of order_event, inventory_event, and rider_location events."""
        now_dt = datetime.now(timezone.utc)
        now_iso = now_dt.isoformat()
        now_ms = int(now_dt.timestamp() * 1000)
        rain_mode = demo_state["rain_mode"]
        target_stores = demo_state["target_stores"]

        emitted = 0
        for _ in range(batch_size):
            roll = random.random()

            # 1. Order event (~35% of stream, or higher during rain)
            if roll < (0.42 if rain_mode else 0.35):
                # Lifecycle completion of an active order (~35% chance)
                if self.active_orders and random.random() < 0.65:
                    ord_ev = self.active_orders.pop(0)
                    ord_ev["status"] = "cancelled" if random.random() < 0.04 else "delivered"
                    ord_ev["timestamp"] = now_iso
                    ord_ev["event_epoch_ms"] = now_ms
                    self.producer.produce(
                        TOPIC_ORDER_EVENTS,
                        key=ord_ev["store_id"],
                        value=orjson.dumps(ord_ev),
                        callback=self._on_delivery,
                    )
                    emitted += 1
                    continue

                cust = random.choice(self.customer_pool)
                if rain_mode and random.random() < 0.68:
                    store_id = random.choice(target_stores)
                    store = self.store_map.get(store_id, random.choice(self.stores))
                else:
                    store = random.choice(self.stores)
                    store_id = store["store_id"]

                if rain_mode and self.rain_skus and random.random() < 0.78:
                    chosen_skus = random.sample(self.rain_skus, k=random.randint(2, 4))
                    items = [{"sku": p["sku"], "qty": random.randint(2, 4)} for p in chosen_skus]
                elif self.sample_baskets:
                    basket = random.choice(self.sample_baskets)
                    items = [{"sku": s, "qty": 1} for s in basket[:4]]
                else:
                    p = random.choice(self.products)
                    items = [{"sku": p["sku"], "qty": 1}]

                cart_value = round(
                    sum(self.product_map[it["sku"]]["unit_price"] * it["qty"] for it in items if it["sku"] in self.product_map),
                    2,
                )
                order_id = f"ORD-{now_ms}-{uuid.uuid4().hex[:6]}"
                order_lat = round(store["lat"] + random.uniform(-0.004, 0.004), 6)
                order_lon = round(store["lon"] + random.uniform(-0.004, 0.004), 6)
                order_lat = round(store["lat"] + random.uniform(-0.004, 0.004), 6)
                order_lon = round(store["lon"] + random.uniform(-0.004, 0.004), 6)
                order_payload = {
                    "order_id": order_id,
                    "customer_id": cust["customer_id"],
                    "customer_name": cust["customer_name"],
                    "store_id": store_id,
                    "items": items,
                    "cart_value": cart_value,
                    "lat": order_lat,
                    "lon": order_lon,
                    "h3_index": latlon_to_h3(order_lat, order_lon),
                    "status": "placed",
                    "timestamp": now_iso,
                    "event_epoch_ms": now_ms,
                    "weather_condition": demo_state["weather_condition"],
                    "temperature_c": 24.5 if rain_mode else 30.2,
                    "rainfall_mm": demo_state["rainfall_mm"],
                    "weather_flag": 1 if rain_mode else 0,
                    "festival_flag": demo_state["festival_flag"],
                    "demo_rain_active": rain_mode,
                }
                self.producer.produce(
                    TOPIC_ORDER_EVENTS,
                    key=store_id,
                    value=orjson.dumps(order_payload),
                    callback=self._on_delivery,
                )
                emitted += 1
                self.active_orders.append(order_payload.copy())

                # Emit corresponding inventory sale events
                for it in items:
                    inv_payload = {
                        "event_id": uuid.uuid4().hex[:12],
                        "store_id": store_id,
                        "sku": it["sku"],
                        "qty_change": -int(it["qty"]),
                        "reason": "sale",
                        "order_id": order_id,
                        "timestamp": now_iso,
                        "event_epoch_ms": now_ms,
                    }
                    self.producer.produce(
                        TOPIC_INVENTORY_EVENTS,
                        key=store_id,
                        value=orjson.dumps(inv_payload),
                        callback=self._on_delivery,
                    )
                    emitted += 1

            # 2. Standalone inventory event (restock / damage / return) (~25%)
            elif roll < 0.65:
                store = random.choice(self.stores)
                prod = random.choice(self.rain_skus if (rain_mode and self.rain_skus) else self.products)
                r_roll = random.random()
                if r_roll < 0.72:
                    reason, qty = "restock", random.randint(5, 20)
                elif r_roll < 0.88:
                    reason, qty = "return", random.randint(1, 3)
                else:
                    reason, qty = "damage", -random.randint(1, 3)

                # During rain demo, avoid auto-restocking target_stores on tea/snacks/bread so they visibly drain
                if rain_mode and store["store_id"] in target_stores and reason == "restock":
                    reason, qty = "sale", -random.randint(2, 5)

                inv_payload = {
                    "event_id": uuid.uuid4().hex[:12],
                    "store_id": store["store_id"],
                    "sku": prod["sku"],
                    "qty_change": qty,
                    "reason": reason,
                    "order_id": "",
                    "timestamp": now_iso,
                    "event_epoch_ms": now_ms,
                }
                self.producer.produce(
                    TOPIC_INVENTORY_EVENTS,
                    key=store["store_id"],
                    value=orjson.dumps(inv_payload),
                    callback=self._on_delivery,
                )
                emitted += 1

            # 3. Rider location ping (~40%)
            else:
                rider = random.choice(self.riders)
                rider["lat"] = max(rider["home_lat"] - 0.003, min(rider["home_lat"] + 0.003, rider["lat"] + random.uniform(-0.00035, 0.00035)))
                rider["lon"] = max(rider["home_lon"] - 0.003, min(rider["home_lon"] + 0.003, rider["lon"] + random.uniform(-0.00035, 0.00035)))
                rider["speed_kmph"] = round(random.uniform(14.0, 34.0), 2)
                rider_payload = {
                    "rider_id": rider["rider_id"],
                    "lat": round(rider["lat"], 6),
                    "lon": round(rider["lon"], 6),
                    "h3_index": latlon_to_h3(rider["lat"], rider["lon"]),
                    "status": rider["status"],
                    "speed_kmph": rider["speed_kmph"],
                    "timestamp": now_iso,
                    "event_epoch_ms": now_ms,
                }
                self.producer.produce(
                    TOPIC_RIDER_LOCATIONS,
                    key=rider["rider_id"],
                    value=orjson.dumps(rider_payload),
                    callback=self._on_delivery,
                )
                emitted += 1

        self.producer.poll(0)
        self.produced_count += emitted
        return emitted

    def run(self, duration_seconds: int = 0) -> None:
        """Continuously emit events at configured rate until stopped or duration expires."""
        start = time.monotonic()
        last_stat = start
        window_emitted = 0
        batch_credit = 0.0

        def _stop(_sig, _frame):
            self.running = False

        signal.signal(signal.SIGINT, _stop)
        signal.signal(signal.SIGTERM, _stop)

        logger.info("Simulator started (initial target_eps=%d)", self.target_eps)
        while self.running:
            loop_start = time.monotonic()
            if duration_seconds > 0 and (loop_start - start) >= duration_seconds:
                break

            demo_state = self._read_demo_state()
            if demo_state["paused"]:
                time.sleep(0.25)
                continue

            eps = demo_state["rate_eps"]
            ticks_per_sec = 20 if eps >= 200 else 10
            batch_credit += eps * 0.72 / ticks_per_sec
            batch_target = int(batch_credit)
            batch_credit -= batch_target
            emitted = self.emit_batch(batch_target, demo_state) if batch_target else 0
            window_emitted += emitted

            now = time.monotonic()
            if now - last_stat >= 1.0:
                actual_eps = window_emitted / (now - last_stat)
                try:
                    pipe = self.redis.pipeline()
                    pipe.incrby("metrics:produced_total", window_emitted)
                    pipe.set("metrics:simulator_eps", f"{actual_eps:.1f}")
                    pipe.execute()
                except Exception:
                    pass
                logger.info(
                    "rate=%.0f eps | rain=%s | total=%d | errs=%d",
                    actual_eps,
                    demo_state["rain_mode"],
                    self.produced_count,
                    self.delivery_errors,
                )
                window_emitted = 0
                last_stat = now

            elapsed = time.monotonic() - loop_start
            sleep_for = (1.0 / ticks_per_sec) - elapsed
            if sleep_for > 0:
                time.sleep(sleep_for)

        self.producer.flush(10)
        logger.info("Simulator stopped. Total emitted=%d, errors=%d", self.produced_count, self.delivery_errors)


def main() -> None:
    parser = argparse.ArgumentParser(description="QuickCart Kafka live event simulator")
    parser.add_argument("--rate", type=int, default=30, help="Target events/sec")
    parser.add_argument("--duration", type=int, default=0, help="Run duration in seconds (0=forever)")
    args = parser.parse_args()
    sim = QuickCartSimulator(target_eps=args.rate)
    sim.run(duration_seconds=args.duration)


if __name__ == "__main__":
    main()
