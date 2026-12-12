"""Bootstrap Redis hot operational state from validated raw reference files."""

from __future__ import annotations

import csv
import json
import logging
import argparse
from collections import Counter
import redis

from backend.config import RAW_DIR, REDIS_URL
from backend.geo import latlon_to_h3

logging.basicConfig(level=logging.INFO, format="%(asctime)s [bootstrap] %(message)s")
logger = logging.getLogger(__name__)


def bootstrap_redis(redis_url: str = REDIS_URL, reset_stock: bool = True) -> dict:
    """Load 20 dark stores, 2,000 SKUs, initial stock, and initial riders into Redis."""
    r = redis.Redis.from_url(redis_url, decode_responses=True)
    r.ping()

    # 1. Load stores
    stores: list[dict] = []
    with open(RAW_DIR / "stores_reference.csv", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            lat = float(row["lat"])
            lon = float(row["lon"])
            store = {
                "store_id": row["store_id"],
                "store_name": row["store_name"],
                "lat": lat,
                "lon": lon,
                "capacity": int(row["capacity"]),
                "h3_index": latlon_to_h3(lat, lon),
            }
            stores.append(store)

    pipe = r.pipeline()
    pipe.delete("stores:meta")
    for s in stores:
        pipe.hset("stores:meta", s["store_id"], json.dumps(s))
    pipe.execute()

    # 2. Compute SKU popularity from historical order_items so opening stock is realistic
    sku_pop = Counter()
    with open(RAW_DIR / "order_items.csv", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            sku_pop[row["sku"]] += int(row["qty"])

    products: list[dict] = []
    with open(RAW_DIR / "product_catalogue.csv", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            name_lower = row["product_name"].lower()
            aisle_lower = row["aisle"].lower()
            dept_lower = row["department"].lower()
            is_rain_surge = any(
                k in name_lower or k in aisle_lower or k in dept_lower
                for k in ("tea", "chai", "snack", "bread", "bakery", "cookie", "chip", "biscuit", "cracker")
            )
            products.append(
                {
                    "sku": int(row["sku"]),
                    "product_name": row["product_name"],
                    "aisle_id": int(row["aisle_id"]),
                    "department_id": int(row["department_id"]),
                    "aisle": row["aisle"],
                    "department": row["department"],
                    "unit_price": float(row["unit_price_est"]),
                    "is_rain_surge": is_rain_surge,
                }
            )

    pipe = r.pipeline()
    pipe.delete("products:meta")
    for p in products:
        pipe.hset("products:meta", str(p["sku"]), json.dumps(p))
    pipe.execute()

    # 3. Initialize live stock per store per SKU (20 x 2,000 = 40,000 entries)
    if reset_stock:
        for s in stores:
            sid = s["store_id"]
            cap_factor = s["capacity"] / 1000.0
            stock_map = {}
            for p in products:
                pop = sku_pop.get(str(p["sku"]), 5)
                base_qty = min(80, max(18, int((18 + pop * 0.15) * cap_factor)))
                stock_map[str(p["sku"])] = base_qty
            pipe = r.pipeline()
            pipe.delete(f"inv:{sid}")
            pipe.hset(f"inv:{sid}", mapping=stock_map)
            pipe.execute()

    # 4. Initialize riders from latest timestamps in rider_location.csv
    latest_riders: dict[str, dict] = {}
    with open(RAW_DIR / "rider_location.csv", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            rid = row["rider_id"]
            if rid not in latest_riders or row["timestamp"] >= latest_riders[rid]["timestamp"]:
                latest_riders[rid] = {
                    "rider_id": rid,
                    "status": row["status"],
                    "speed_kmph": float(row["speed_kmph"]),
                    "timestamp": row["timestamp"],
                }

    # Ensure at least half the riders start available for instant assignment
    pipe = r.pipeline()
    pipe.delete("riders:state", "riders:available")
    for idx, (rid, info) in enumerate(sorted(latest_riders.items())):
        home = stores[idx % len(stores)]
        info["lat"] = home["lat"] + ((idx % 5) - 2) * 0.00045
        info["lon"] = home["lon"] + ((idx % 7) - 3) * 0.0004
        info["home_store_id"] = home["store_id"]
        info["h3_index"] = latlon_to_h3(info["lat"], info["lon"])
        info["timestamp"] = "simulated-start"
        if idx % 2 == 0:
            info["status"] = "available"
        pipe.hset("riders:state", rid, json.dumps(info))
        if info["status"] == "available":
            pipe.sadd("riders:available", rid)
    pipe.execute()

    # 5. Initialize demo & telemetry state
    r.hset(
        "demo:state",
        mapping={
            "rain_mode": "0",
            "rainfall_mm": "0.4",
            "weather_condition": "clear",
            "simulated_hour": "18",
            "festival_flag": "0",
            "target_stores": json.dumps(["STORE01", "STORE02"]),
        },
    )
    r.setnx("metrics:produced_total", "0")
    r.setnx("metrics:consumed_total", "0")

    summary = {
        "stores": len(stores),
        "skus": len(products),
        "stock_entries": len(stores) * len(products),
        "riders": len(latest_riders),
    }
    logger.info("Bootstrapped Redis: %s", summary)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Initialize QuickCart Redis reference data")
    parser.add_argument("--preserve-stock", action="store_true", help="Update references while keeping current inventory quantities")
    args = parser.parse_args()
    bootstrap_redis(reset_stock=not args.preserve_stock)
