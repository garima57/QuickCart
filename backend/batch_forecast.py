"""Batch 4-hour AI demand forecaster -> generates prioritized Restock List in Redis."""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone

import joblib
import numpy as np
import pandas as pd
import redis

from backend.config import MODELS_DIR, REDIS_PUBSUB_CHANNEL, REDIS_URL

logging.basicConfig(level=logging.INFO, format="%(asctime)s [batch-forecast] %(message)s")
logger = logging.getLogger(__name__)


def compute_restock_list(redis_url: str = REDIS_URL, top_n: int = 100) -> list[dict]:
    """Predict next-4-hour demand per (store, SKU) and rank store restock deficits."""
    r = redis.Redis.from_url(redis_url, decode_responses=True)
    artifact = joblib.load(MODELS_DIR / "demand_model.joblib")
    model = artifact["model"]
    features = artifact["features"]
    sku_base_vel = artifact["sku_base_vel"]
    store_scale = artifact["store_scale"]

    demo = r.hgetall("demo:state")
    rain_mode = demo.get("rain_mode", "0") == "1"
    rainfall_mm = float(demo.get("rainfall_mm", "24.5" if rain_mode else "0.4"))
    weather_flag = 1 if rain_mode else 0
    festival_flag = int(demo.get("festival_flag", "0"))
    hour = int(demo.get("simulated_hour", datetime.now(timezone.utc).hour))
    block_4h = (hour // 4) * 4
    dow = datetime.now(timezone.utc).weekday()

    stores = [json.loads(v) for v in r.hvals("stores:meta")]
    products = [json.loads(v) for v in r.hvals("products:meta")]

    # Focus scoring on active high-velocity & rain-sensitive SKUs + any low-stock SKUs
    candidate_prods = sorted(
        products,
        key=lambda p: (1 if p.get("is_rain_surge") else 0, sku_base_vel.get(p["sku"], 0.0)),
        reverse=True,
    )[:250]

    rows = []
    meta_rows = []
    for s in stores:
        sid = s["store_id"]
        store_num = int(sid.replace("STORE", ""))
        inv_map = r.hgetall(f"inv:{sid}")
        s_scale = store_scale.get(sid, 1.0)
        for p in candidate_prods:
            sku = p["sku"]
            cur_stock = int(inv_map.get(str(sku), 0))
            rows.append(
                {
                    "store_num": store_num,
                    "sku_base_vel": sku_base_vel.get(sku, 0.05),
                    "store_scale": s_scale,
                    "is_rain_surge": 1 if p.get("is_rain_surge") else 0,
                    "department_id": p["department_id"],
                    "block_4h": block_4h,
                    "order_dow": dow,
                    "rainfall_mm": rainfall_mm,
                    "weather_flag": weather_flag,
                    "festival_flag": festival_flag,
                }
            )
            meta_rows.append((sid, p, cur_stock))

    X = pd.DataFrame(rows)[features]
    preds = np.maximum(1.0, model.predict(X))
    if rain_mode:
        # Apply live heavy-rain tea/snacks/bread multiplier
        surge_mask = X["is_rain_surge"].to_numpy() == 1
        preds[surge_mask] = preds[surge_mask] * 2.2 + 8.0

    restock_items = []
    for pred, (sid, prod, cur_stock) in zip(preds, meta_rows):
        pred_4h = int(np.ceil(pred))
        # Target buffer = predicted 4h demand + safety stock (8 units)
        target_qty = pred_4h + 8
        deficit = target_qty - cur_stock
        if deficit > 0:
            urgency = "CRITICAL" if cur_stock <= 5 else ("HIGH" if deficit >= 15 else "MEDIUM")
            restock_items.append(
                {
                    "store_id": sid,
                    "sku": prod["sku"],
                    "product_name": prod["product_name"],
                    "department": prod["department"],
                    "is_rain_surge": bool(prod.get("is_rain_surge")),
                    "current_stock": cur_stock,
                    "predicted_4h_demand": pred_4h,
                    "suggested_restock_qty": int(deficit),
                    "urgency": urgency,
                }
            )

    urgency_rank = {"CRITICAL": 0, "HIGH": 1, "MEDIUM": 2}
    restock_items.sort(key=lambda x: (urgency_rank[x["urgency"]], -x["suggested_restock_qty"]))
    top_items = restock_items[:top_n]

    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "rain_mode": rain_mode,
        "rainfall_mm": rainfall_mm,
        "total_skus_needing_restock": len(restock_items),
        "critical_count": sum(1 for x in restock_items if x["urgency"] == "CRITICAL"),
        "items": top_items,
    }
    r.set("restock:latest", json.dumps(summary))
    r.publish(
        REDIS_PUBSUB_CHANNEL,
        json.dumps({"type": "restock_update", "data": summary}),
    )
    logger.info(
        "Computed 4h forecast restock list: %d SKUs need restock (critical=%d, rain=%s)",
        len(restock_items),
        summary["critical_count"],
        rain_mode,
    )
    return top_items


if __name__ == "__main__":
    compute_restock_list()
