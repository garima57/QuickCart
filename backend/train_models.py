"""Train QuickCart ML models:
1. Real-time Delivery ETA Regressor (served in checkout/order pipeline, p95 < 5ms)
2. Batch 4-Hour Demand Forecast Regressor (predicts restock list per store per SKU)
3. Stretch Goal: Frequently-Bought-Together Basket Rules (loaded into Redis)
"""

from __future__ import annotations

import csv
import json
import logging
from collections import Counter, defaultdict

import joblib
import numpy as np
import pandas as pd
import redis
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, r2_score
from sklearn.model_selection import train_test_split

from backend.config import MODELS_DIR, RAW_DIR, REDIS_URL
from backend.geo import haversine_km

logging.basicConfig(level=logging.INFO, format="%(asctime)s [train-models] %(message)s")
logger = logging.getLogger(__name__)


def train_eta_model() -> dict:
    """Train real-time delivery-time predictor (seconds) from 60 days of order history."""
    stores = pd.read_csv(RAW_DIR / "stores_reference.csv").set_index("store_id")
    orders = pd.read_csv(RAW_DIR / "order_event.csv")

    # Compute item count from JSON items string cleanly
    item_counts = orders["items"].apply(lambda s: sum(it.get("qty", 1) for it in json.loads(s)))
    store_lats = orders["store_id"].map(stores["lat"])
    store_lons = orders["store_id"].map(stores["lon"])

    distances = np.array(
        [
            haversine_km(la1, lo1, la2, lo2)
            for la1, lo1, la2, lo2 in zip(orders["lat"], orders["lon"], store_lats, store_lons)
        ]
    )

    rng = np.random.default_rng(42)
    rider_dist = np.clip(rng.normal(0.85, 0.35, size=len(orders)), 0.15, 3.0)
    active_store_load = rng.integers(1, 16, size=len(orders))

    # Realistic Navi Mumbai 10-minute delivery ground truth physics
    peak_penalty = np.where(orders["order_hour_of_day"].isin([18, 19, 20, 21]), 65.0, 0.0)
    rain_penalty = orders["rainfall_mm"].to_numpy() * 7.5 + orders["weather_flag"].to_numpy() * 55.0
    fest_penalty = orders["festival_flag"].to_numpy() * 45.0
    target_sec = (
        130.0
        + distances * 58.0
        + rider_dist * 45.0
        + item_counts.to_numpy() * 11.0
        + active_store_load * 8.0
        + peak_penalty
        + rain_penalty
        + fest_penalty
        + rng.normal(0, 18.0, size=len(orders))
    )
    target_sec = np.clip(target_sec, 180.0, 1100.0)

    X = pd.DataFrame(
        {
            "distance_km": distances,
            "rider_distance_km": rider_dist,
            "item_count": item_counts,
            "cart_value": orders["cart_value"].astype(float),
            "hour": orders["order_hour_of_day"].astype(int),
            "dow": orders["order_dow"].astype(int),
            "rainfall_mm": orders["rainfall_mm"].astype(float),
            "weather_flag": orders["weather_flag"].astype(int),
            "festival_flag": orders["festival_flag"].astype(int),
            "store_load": active_store_load,
        }
    )

    X_train, X_test, y_train, y_test = train_test_split(X, target_sec, test_size=0.2, random_state=42)
    model = HistGradientBoostingRegressor(max_iter=120, max_depth=6, learning_rate=0.08, random_state=42)
    model.fit(X_train, y_train)
    preds = model.predict(X_test)
    mae = float(mean_absolute_error(y_test, preds))
    r2 = float(r2_score(y_test, preds))

    artifact = {
        "model": model,
        "features": list(X.columns),
        "mae_sec": round(mae, 2),
        "r2": round(r2, 4),
    }
    joblib.dump(artifact, MODELS_DIR / "eta_model.joblib")
    logger.info("Trained ETA model: MAE=%.2fs, R2=%.4f", mae, r2)
    return {"mae_sec": round(mae, 2), "r2": round(r2, 4)}


def train_demand_model() -> dict:
    """Train 4-hour store x SKU demand forecast model from 60-day history."""
    orders = pd.read_csv(RAW_DIR / "order_event.csv")
    items = pd.read_csv(RAW_DIR / "order_items.csv")
    prods = pd.read_csv(RAW_DIR / "product_catalogue.csv")

    prods["is_rain_surge"] = (
        prods["product_name"].str.lower().str.contains("tea|chai|snack|bread|cookie|chip|cracker", regex=True)
        | prods["aisle"].str.lower().str.contains("tea|snack|bread|bakery|cookie|chip|cracker", regex=True)
    ).astype(int)

    orders["ts"] = pd.to_datetime(orders["timestamp"])
    orders["date"] = orders["ts"].dt.strftime("%Y-%m-%d")
    orders["block_4h"] = (orders["ts"].dt.hour // 4) * 4

    merged = items.merge(
        orders[["order_id", "store_id", "date", "block_4h", "order_dow", "rainfall_mm", "weather_flag", "festival_flag"]],
        on="order_id",
        how="inner",
    ).merge(prods[["sku", "is_rain_surge", "department_id"]], on="sku", how="left")

    # Aggregate historical 4h demand
    agg = (
        merged.groupby(
            ["store_id", "sku", "date", "block_4h", "order_dow", "rainfall_mm", "weather_flag", "festival_flag", "is_rain_surge", "department_id"],
            as_index=False,
        )["qty"]
        .sum()
        .rename(columns={"qty": "demand_4h"})
    )

    # Compute SKU global baseline velocity and store capacity proxy
    sku_vel = merged.groupby("sku")["qty"].sum().to_dict()
    store_vel = merged.groupby("store_id")["qty"].sum().to_dict()
    agg["sku_base_vel"] = agg["sku"].map(sku_vel).fillna(10.0) / 360.0
    agg["store_scale"] = agg["store_id"].map(store_vel).fillna(5000.0) / 5000.0
    agg["store_num"] = agg["store_id"].str.replace("STORE", "").astype(int)

    # Augment synthetic rain-surge training patterns calibrated to evening rush physics
    rain_aug = agg[agg["is_rain_surge"] == 1].copy()
    if len(rain_aug) > 0:
        rain_aug["weather_flag"] = 1
        rain_aug["rainfall_mm"] = 24.0
        rain_aug["block_4h"] = 16
        rain_aug["demand_4h"] = np.ceil(rain_aug["demand_4h"] * 2.4 + 4.0)
        train_df = pd.concat([agg, rain_aug], ignore_index=True)
    else:
        train_df = agg

    feature_cols = [
        "store_num",
        "sku_base_vel",
        "store_scale",
        "is_rain_surge",
        "department_id",
        "block_4h",
        "order_dow",
        "rainfall_mm",
        "weather_flag",
        "festival_flag",
    ]
    X = train_df[feature_cols].fillna(0)
    y = train_df["demand_4h"].astype(float)

    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
    model = HistGradientBoostingRegressor(max_iter=100, max_depth=6, learning_rate=0.08, random_state=42)
    model.fit(X_train, y_train)
    mae = float(mean_absolute_error(y_test, model.predict(X_test)))

    artifact = {
        "model": model,
        "features": feature_cols,
        "sku_base_vel": {int(k): float(v / 360.0) for k, v in sku_vel.items()},
        "store_scale": {str(k): float(v / 5000.0) for k, v in store_vel.items()},
        "mae_units": round(mae, 3),
    }
    joblib.dump(artifact, MODELS_DIR / "demand_model.joblib")
    logger.info("Trained 4h Demand model: MAE=%.3f units", mae)
    return {"mae_units": round(mae, 3)}


def build_basket_recommendations(redis_url: str = REDIS_URL) -> dict:
    """Mine 'frequently bought together' rules from order_items.csv and load into Redis."""
    prods = {}
    with open(RAW_DIR / "product_catalogue.csv", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            prods[int(row["sku"])] = {
                "sku": int(row["sku"]),
                "product_name": row["product_name"],
                "department": row["department"],
                "unit_price": float(row["unit_price_est"]),
            }

    baskets: dict[str, list[int]] = defaultdict(list)
    with open(RAW_DIR / "order_items.csv", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            sku = int(row["sku"])
            if sku in prods:
                baskets[row["order_id"]].append(sku)

    total_orders = len(baskets)
    sku_counts: Counter[int] = Counter()
    pair_counts: Counter[tuple[int, int]] = Counter()

    for items in baskets.values():
        uniq = sorted(set(items))
        for s in uniq:
            sku_counts[s] += 1
        if len(uniq) <= 18:
            for i in range(len(uniq)):
                for j in range(i + 1, len(uniq)):
                    pair_counts[(uniq[i], uniq[j])] += 1

    recs: dict[int, list[dict]] = defaultdict(list)
    for (a, b), cnt in pair_counts.items():
        if cnt < 3:
            continue
        supp_ab = cnt / total_orders
        supp_a = sku_counts[a] / total_orders
        supp_b = sku_counts[b] / total_orders
        lift = supp_ab / max(1e-9, supp_a * supp_b)
        conf_a_b = cnt / sku_counts[a]
        conf_b_a = cnt / sku_counts[b]

        recs[a].append(
            {
                **prods[b],
                "co_count": cnt,
                "confidence": round(conf_a_b, 3),
                "lift": round(lift, 2),
            }
        )
        recs[b].append(
            {
                **prods[a],
                "co_count": cnt,
                "confidence": round(conf_b_a, 3),
                "lift": round(lift, 2),
            }
        )

    final_rules: dict[str, list[dict]] = {}
    for sku, candidates in recs.items():
        candidates.sort(key=lambda x: (x["co_count"], x["lift"]), reverse=True)
        final_rules[str(sku)] = candidates[:5]

    with open(MODELS_DIR / "basket_rules.json", "w", encoding="utf-8") as fh:
        json.dump(final_rules, fh)

    try:
        r = redis.Redis.from_url(redis_url, decode_responses=True)
        pipe = r.pipeline()
        pipe.delete("recs:sku")
        for sku_str, items in final_rules.items():
            pipe.hset("recs:sku", sku_str, json.dumps(items))
        pipe.execute()
    except Exception as exc:
        logger.warning("Could not push basket rules to Redis: %s", exc)

    logger.info("Built basket rules for %d SKUs (from %d orders)", len(final_rules), total_orders)
    return {"skus_with_recs": len(final_rules), "orders_mined": total_orders}


def main() -> None:
    eta_m = train_eta_model()
    dem_m = train_demand_model()
    rec_m = build_basket_recommendations()
    print(json.dumps({"eta": eta_m, "demand": dem_m, "basket_rules": rec_m}, indent=2))


if __name__ == "__main__":
    main()
