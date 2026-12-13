"""FastAPI Order Service, AI ETA Scoring, Store-Ops API, Gold Analytics, and WebSocket Push Server."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import joblib
import numpy as np
import orjson
import pandas as pd
import redis
import redis.asyncio as aioredis
from confluent_kafka import Producer, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from backend.batch_forecast import compute_restock_list
from backend.config import (
    ALL_TOPICS,
    BASE_DIR,
    GOLD_DIR,
    H3_RESOLUTION,
    KAFKA_BOOTSTRAP_SERVERS,
    LOW_STOCK_THRESHOLD,
    MODELS_DIR,
    REDIS_PUBSUB_CHANNEL,
    REDIS_URL,
    SLA_SECONDS,
    TOPIC_INVENTORY_EVENTS,
    TOPIC_ORDER_EVENTS,
)
from backend.geo import haversine_km, h3_cell_center, h3_to_boundary, latlon_to_h3

logging.basicConfig(level=logging.INFO, format="%(asctime)s [order-service] %(message)s")
logger = logging.getLogger(__name__)

FRONTEND_DIR = BASE_DIR / "frontend"


class CartItem(BaseModel):
    sku: int
    qty: int = Field(ge=1, le=50)


class EtaRequest(BaseModel):
    lat: float
    lon: float
    items: list[CartItem]


class CreateOrderRequest(BaseModel):
    customer_id: str = "CUST-WEB-01"
    customer_name: str = "Utkarsh Tiwari"
    lat: float
    lon: float
    items: list[CartItem]


class RainDemoRequest(BaseModel):
    enabled: bool
    drain_target_stores: bool = True


class RestockActionRequest(BaseModel):
    store_id: str | None = None
    sku: int | None = None
    qty: int = 30
    restock_critical: bool = False


class SimulatorControlRequest(BaseModel):
    rate_eps: int | None = None
    paused: bool | None = None


class SaarthiBeaconRequest(BaseModel):
    key: str = Field(min_length=1, max_length=256)


class ConnectionManager:
    """Manages active WebSocket clients for zero-polling push updates."""

    def __init__(self) -> None:
        self.clients: set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.clients.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self.clients.discard(ws)

    async def broadcast(self, message: str) -> None:
        if not self.clients:
            return
        dead: list[WebSocket] = []
        for ws in list(self.clients):
            try:
                await ws.send_text(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.clients.discard(ws)


class AppState:
    def __init__(self) -> None:
        self.redis = redis.Redis.from_url(REDIS_URL, decode_responses=True)
        self.aredis: aioredis.Redis | None = None
        self.producer = Producer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 2,
            }
        )
        self.ws_manager = ConnectionManager()
        self.eta_artifact: dict | None = None
        self.stores: list[dict] = []
        self.store_map: dict[str, dict] = {}
        self.products: list[dict] = []
        self.product_map: dict[int, dict] = {}
        self._bg_tasks: list[asyncio.Task] = []

    def load_assets(self) -> None:
        eta_path = MODELS_DIR / "eta_model.joblib"
        if eta_path.exists():
            self.eta_artifact = joblib.load(eta_path)
            logger.info("Loaded real-time ETA model (MAE=%.2fs)", self.eta_artifact.get("mae_sec", 0.0))

        self.stores = sorted(
            [json.loads(v) for v in self.redis.hvals("stores:meta")],
            key=lambda s: s["store_id"],
        )
        self.store_map = {s["store_id"]: s for s in self.stores}
        self.products = sorted(
            [json.loads(v) for v in self.redis.hvals("products:meta")],
            key=lambda p: p["sku"],
        )
        self.product_map = {p["sku"]: p for p in self.products}


state = AppState()


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(math.ceil((p / 100.0) * len(s))) - 1))
    return round(float(s[idx]), 2)


_BROKER_CACHE: dict[str, Any] = {"checked_at": 0.0, "brokers": [], "topic_partitions": {}}
_KAFKA_RATE_SAMPLE_INTERVAL_SEC = 5.0
_SAARTHI_URL = "https://cdefohsbowuuafbohiyc.supabase.co/functions/v1/coding-grader"
_SAARTHI_PUBLISHABLE_KEY = "sb_publishable_RxOKU9t5jG9o3rRtkCRcAw_cbHu76vP"
_saarthi_beacon_key: str | None = None
_saarthi_beacon_active = False
_saarthi_beacon_task: asyncio.Task | None = None
_saarthi_beacon_status: dict[str, Any] = {
    "active": False, "last_sent_at": None, "last_result": "Not connected"
}


def _kafka_records_per_second(
    previous: dict[tuple[str, int], int] | None,
    current: dict[tuple[str, int], int],
    elapsed_seconds: float,
) -> float:
    if previous is None or elapsed_seconds <= 0:
        return 0.0
    records = sum(
        max(0, current[key] - previous_offset)
        for key, previous_offset in previous.items()
        if key in current
    )
    return round(records / elapsed_seconds, 1)


def _active_worker_lag(worker_lag: dict[str, str], active_worker_ids: set[str]) -> int:
    return sum(max(0, int(worker_lag.get(worker_id, 0))) for worker_id in active_worker_ids)


def _get_kafka_brokers() -> list[dict[str, Any]]:
    now = time.monotonic()
    if now - _BROKER_CACHE["checked_at"] >= 5.0:
        try:
            admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
            meta = admin.list_topics(timeout=1.5)
            _BROKER_CACHE["brokers"] = [
                {"id": b.id, "host": b.host, "port": b.port}
                for b in meta.brokers.values()
            ]
            _BROKER_CACHE["topic_partitions"] = {
                name: len(topic.partitions)
                for name, topic in meta.topics.items()
                if name in ALL_TOPICS and topic.error is None
            }
        except Exception:
            _BROKER_CACHE["brokers"] = []
            _BROKER_CACHE["topic_partitions"] = {}
        _BROKER_CACHE["checked_at"] = now
    return list(_BROKER_CACHE["brokers"])


def _read_kafka_offsets() -> dict[tuple[str, int], int]:
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    metadata = admin.list_topics(timeout=3.0)
    requested_offsets = {
        TopicPartition(topic_name, partition_id): OffsetSpec.latest()
        for topic_name in ALL_TOPICS
        if (topic := metadata.topics.get(topic_name)) is not None and topic.error is None
        for partition_id in topic.partitions
    }
    if not requested_offsets:
        raise RuntimeError("Kafka returned no event-topic partitions")

    futures = admin.list_offsets(requested_offsets, request_timeout=3.0)
    return {
        (partition.topic, partition.partition): int(future.result(timeout=4.0).offset)
        for partition, future in futures.items()
    }


async def _kafka_rate_sampler() -> None:
    previous_offsets: dict[tuple[str, int], int] | None = None
    previous_sampled_at: float | None = None
    while True:
        try:
            current_offsets = await asyncio.to_thread(_read_kafka_offsets)
        except Exception as exc:
            logger.warning("Kafka throughput sample unavailable (%s)", type(exc).__name__)
            state.redis.set("metrics:kafka_eps_status", "unavailable")
        else:
            sampled_at = time.monotonic()
            if previous_offsets is None or previous_sampled_at is None:
                kafka_eps = 0.0
                status = "warming"
            else:
                kafka_eps = _kafka_records_per_second(
                    previous_offsets, current_offsets, sampled_at - previous_sampled_at
                )
                status = "ready"
            state.redis.set("metrics:kafka_eps", f"{kafka_eps:.1f}")
            state.redis.set("metrics:kafka_eps_status", status)
            state.redis.set("metrics:kafka_eps_sampled_at_ms", str(int(time.time() * 1000)))
            previous_offsets = current_offsets
            previous_sampled_at = sampled_at
        await asyncio.sleep(_KAFKA_RATE_SAMPLE_INTERVAL_SEC)


def _compute_telemetry() -> dict[str, Any]:
    r = state.redis
    now_ms = int(time.time() * 1000)
    e2e_raw = r.lrange("metrics:e2e_latencies", 0, 499)
    ai_raw = r.lrange("metrics:ai_latencies", 0, 299)
    e2e_vals = [float(x) for x in e2e_raw] if e2e_raw else []
    ai_vals = [float(x) for x in ai_raw] if ai_raw else []

    worker_eps_map = r.hgetall("metrics:worker_eps")
    worker_writes_map = r.hgetall("metrics:worker_hot_writes_eps")
    worker_hb = r.hgetall("metrics:worker_heartbeats")
    active_workers = [
        {"worker_id": wid, "eps": float(worker_eps_map.get(wid, 0.0)),
         "hot_writes_eps": float(worker_writes_map.get(wid, 0.0))}
        for wid, ts in worker_hb.items()
        if (now_ms - int(ts)) < 10_000
    ]
    total_worker_eps = round(sum(w["eps"] for w in active_workers), 1)
    hot_writes_ps = round(sum(w["hot_writes_eps"] for w in active_workers), 1)
    try:
        gold_report = json.loads((GOLD_DIR / "data_quality_report.json").read_text(encoding="utf-8"))
        gold_rows = sum(int(gold_report.get(key, 0)) for key in (
            "gold_store_hourly_rows", "gold_stockout_rows", "gold_sla_rows"))
    except (OSError, ValueError, TypeError):
        gold_rows = 0
    try:
        source_report = json.loads((BASE_DIR / "raw" / "VALIDATION_REPORT.json").read_text(encoding="utf-8"))
        checks = list(source_report.get("requirements", {}).values())
        dq_checks = sum(value is True for value in checks)
    except (OSError, ValueError, TypeError):
        dq_checks = 0
    sim_eps = float(r.get("metrics:simulator_eps") or 0.0)
    ai_now = int(time.time())
    ai_recent = r.mget([f"metrics:ai_scored:{sec}" for sec in range(ai_now - 9, ai_now + 1)])
    ai_scored_ps = round(sum(int(value or 0) for value in ai_recent) / 10.0, 2)
    kafka_eps = float(r.get("metrics:kafka_eps") or 0.0)
    kafka_eps_status = r.get("metrics:kafka_eps_status") or "warming"
    worker_lag_map = r.hgetall("metrics:worker_lag")
    total_consumer_lag = _active_worker_lag(
        worker_lag_map, {worker["worker_id"] for worker in active_workers}
    )

    return {
        "timestamp_ms": now_ms,
        "produced_total": int(r.get("metrics:produced_total") or 0),
        "consumed_total": int(r.get("metrics:consumed_total") or 0),
        "simulator_eps": round(sim_eps, 1),
        "kafka_eps": round(kafka_eps, 1),
        "kafka_eps_status": kafka_eps_status,
        "stream_worker_eps": total_worker_eps,
        "hot_store_writes_ps": hot_writes_ps,
        "ai_scored_ps": ai_scored_ps,
        "kafka_topic_partitions": dict(_BROKER_CACHE.get("topic_partitions", {})),
        "ws_clients": len(state.ws_manager.clients),
        "gold_rows": gold_rows,
        "dq_checks": dq_checks,
        "consumer_lag": total_consumer_lag,
        "e2e_p50_ms": _percentile(e2e_vals, 50),
        "e2e_p95_ms": _percentile(e2e_vals, 95),
        "e2e_sample_count": len(e2e_vals),
        "ai_p50_ms": _percentile(ai_vals, 50),
        "ai_p95_ms": _percentile(ai_vals, 95),
        "ai_sample_count": len(ai_vals),
        "active_workers": active_workers,
        "kafka_brokers": _get_kafka_brokers(),
        "active_orders_count": int(r.zcard("orders:active") or 0),
        "demo_state": r.hgetall("demo:state"),
    }


def _score_eta_seconds(
    customer_lat: float,
    customer_lon: float,
    store: dict,
    rider_distance_km: float,
    items: list[CartItem],
    cart_value: float,
) -> tuple[float, float]:
    t0 = time.perf_counter()
    dist_km = haversine_km(customer_lat, customer_lon, store["lat"], store["lon"])
    item_count = sum(i.qty for i in items)
    demo = state.redis.hgetall("demo:state")
    rain_mode = demo.get("rain_mode", "0") == "1"
    rainfall_mm = float(demo.get("rainfall_mm", "24.5" if rain_mode else "0.4"))
    weather_flag = 1 if rain_mode else 0
    festival_flag = int(demo.get("festival_flag", "0"))
    hour = int(demo.get("simulated_hour", datetime.now(timezone.utc).hour))
    dow = datetime.now(timezone.utc).weekday()
    store_load = min(20, int(state.redis.zcard("orders:active") or 3))

    if state.eta_artifact is not None:
        features = state.eta_artifact["features"]
        row = pd.DataFrame(
            [
                {
                    "distance_km": dist_km,
                    "rider_distance_km": rider_distance_km,
                    "item_count": item_count,
                    "cart_value": cart_value,
                    "hour": hour,
                    "dow": dow,
                    "rainfall_mm": rainfall_mm,
                    "weather_flag": weather_flag,
                    "festival_flag": festival_flag,
                    "store_load": store_load,
                }
            ]
        )[features]
        eta_sec = float(state.eta_artifact["model"].predict(row)[0])
    else:
        eta_sec = 150.0 + dist_km * 60.0 + rider_distance_km * 45.0 + (120.0 if rain_mode else 0.0)

    ai_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    ai_bucket = int(time.time())
    ai_pipe = state.redis.pipeline()
    ai_pipe.lpush("metrics:ai_latencies", str(ai_ms))
    ai_pipe.ltrim("metrics:ai_latencies", 0, 299)
    ai_pipe.incr(f"metrics:ai_scored:{ai_bucket}")
    ai_pipe.expire(f"metrics:ai_scored:{ai_bucket}", 30)
    ai_pipe.execute()
    return round(max(120.0, eta_sec), 1), ai_ms


def _route_store_and_rider(
    customer_lat: float, customer_lon: float, items: list[CartItem]
) -> dict[str, Any]:
    """Find nearest dark store with ALL items in stock, and nearest free rider."""
    if not state.stores:
        state.load_assets()

    ranked_stores = sorted(
        state.stores,
        key=lambda s: haversine_km(customer_lat, customer_lon, s["lat"], s["lon"]),
    )
    nearest_store = ranked_stores[0]
    sku_keys = [str(i.sku) for i in items]

    chosen_store = None
    rerouted = False
    reroute_reason = ""
    skipped_stores: list[dict] = []

    for idx, store in enumerate(ranked_stores):
        sid = store["store_id"]
        stock_vals = state.redis.hmget(f"inv:{sid}", sku_keys)
        missing = []
        for item, qty_raw in zip(items, stock_vals):
            avail = int(qty_raw or 0)
            if avail < item.qty:
                missing.append({"sku": item.sku, "need": item.qty, "have": avail})
        if not missing:
            chosen_store = store
            if idx > 0:
                rerouted = True
                first_miss = skipped_stores[0]["missing"][0]
                prod_name = state.product_map.get(first_miss["sku"], {}).get("product_name", f"SKU {first_miss['sku']}")
                reroute_reason = (
                    f"Nearest store {nearest_store['store_id']} out of stock on {prod_name} "
                    f"(have {first_miss['have']}, need {first_miss['need']}); auto-rerouted to {sid}"
                )
            break
        skipped_stores.append({"store_id": sid, "missing": missing})

    if chosen_store is None:
        raise HTTPException(
            status_code=409,
            detail={
                "error": "No dark store currently holds full stock for all cart items.",
                "skipped_stores": skipped_stores[:3],
            },
        )

    # Nearest free rider
    avail_ids = list(state.redis.smembers("riders:available"))
    if not avail_ids:
        # Fallback: inspect all riders
        all_riders = [json.loads(v) for v in state.redis.hvals("riders:state")]
        free_riders = [rd for rd in all_riders if rd.get("status") == "available"]
    else:
        raw_riders = state.redis.hmget("riders:state", avail_ids)
        free_riders = [json.loads(v) for v in raw_riders if v]

    if not free_riders:
        raise HTTPException(
            status_code=409,
            detail="No riders are currently available. Please retry in a moment.",
        )

    chosen_rider = min(
        free_riders,
        key=lambda rd: haversine_km(chosen_store["lat"], chosen_store["lon"], rd["lat"], rd["lon"]),
    )
    rider_dist_km = haversine_km(chosen_store["lat"], chosen_store["lon"], chosen_rider["lat"], chosen_rider["lon"])
    store_dist_km = haversine_km(customer_lat, customer_lon, chosen_store["lat"], chosen_store["lon"])

    return {
        "nearest_store": nearest_store,
        "chosen_store": chosen_store,
        "rerouted": rerouted,
        "reroute_reason": reroute_reason,
        "store_distance_km": round(store_dist_km, 2),
        "chosen_rider": chosen_rider,
        "rider_distance_km": round(rider_dist_km, 2),
    }


async def _redis_pubsub_listener() -> None:
    """Listens to Redis Pub/Sub channel and broadcasts live events to WebSocket clients."""
    assert state.aredis is not None
    pubsub = state.aredis.pubsub()
    await pubsub.subscribe(REDIS_PUBSUB_CHANNEL)
    try:
        async for msg in pubsub.listen():
            if msg["type"] == "message":
                await state.ws_manager.broadcast(msg["data"])
    except asyncio.CancelledError:
        await pubsub.unsubscribe(REDIS_PUBSUB_CHANNEL)
        await pubsub.close()


async def _telemetry_broadcaster() -> None:
    """Pushes telemetry snapshots every 1s to connected WebSocket clients."""
    try:
        while True:
            await asyncio.sleep(1.0)
            if state.ws_manager.clients:
                snap = _compute_telemetry()
                await state.ws_manager.broadcast(
                    orjson.dumps({"type": "telemetry", "data": snap}).decode("utf-8")
                )
    except asyncio.CancelledError:
        pass


async def _simulate_customer_order_lifecycle(order_payload: dict, rider: dict) -> None:
    """Advances live customer-placed UI orders through assigned -> delivering -> delivered."""
    try:
        oid = order_payload["order_id"]
        await asyncio.sleep(2.5)
        order_payload["status"] = "delivering"
        order_payload["event_epoch_ms"] = int(time.time() * 1000)
        order_payload["timestamp"] = datetime.now(timezone.utc).isoformat()
        state.producer.produce(TOPIC_ORDER_EVENTS, key=order_payload["store_id"], value=orjson.dumps(order_payload))
        state.producer.poll(0)
        state.redis.publish(
            REDIS_PUBSUB_CHANNEL,
            orjson.dumps({"type": "order_status", "data": order_payload}).decode("utf-8"),
        )

        await asyncio.sleep(6.0)
        order_payload["status"] = "delivered"
        order_payload["event_epoch_ms"] = int(time.time() * 1000)
        order_payload["timestamp"] = datetime.now(timezone.utc).isoformat()
        state.producer.produce(TOPIC_ORDER_EVENTS, key=order_payload["store_id"], value=orjson.dumps(order_payload))
        state.producer.flush(2)

        # Free the rider
        rider["status"] = "available"
        rider.pop("assigned_order_id", None)
        rider["lat"] = order_payload["lat"]
        rider["lon"] = order_payload["lon"]
        state.redis.hset("riders:state", rider["rider_id"], json.dumps(rider))
        state.redis.sadd("riders:available", rider["rider_id"])
        state.redis.publish(
            REDIS_PUBSUB_CHANNEL,
            orjson.dumps({"type": "order_status", "data": order_payload}).decode("utf-8"),
        )
    except Exception as exc:
        logger.warning("Lifecycle simulation error: %s", exc)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    state.load_assets()
    # Latency percentiles are session metrics; discard samples from an earlier process.
    state.redis.delete("metrics:e2e_latencies", "metrics:ai_latencies")
    state.redis.set("metrics:kafka_eps", "0")
    state.redis.set("metrics:kafka_eps_status", "warming")
    state.redis.set("metrics:kafka_eps_sampled_at_ms", "0")
    state.aredis = aioredis.from_url(REDIS_URL, decode_responses=True)
    state._bg_tasks = [
        asyncio.create_task(_redis_pubsub_listener()),
        asyncio.create_task(_telemetry_broadcaster()),
        asyncio.create_task(_kafka_rate_sampler()),
    ]
    yield
    global _saarthi_beacon_active, _saarthi_beacon_key, _saarthi_beacon_task
    _saarthi_beacon_active = False
    _saarthi_beacon_key = None
    if _saarthi_beacon_task and not _saarthi_beacon_task.done():
        _saarthi_beacon_task.cancel()
    for t in state._bg_tasks:
        t.cancel()
    if state.aredis:
        await state.aredis.close()
    state.producer.flush(3)


app = FastAPI(title="QuickCart Real-Time Platform", version="1.0.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# Public Nominatim is used only after an explicit address-search submit (never autocomplete).
# The lock enforces the public service's one-request-per-second policy across this app process.
_GEOCODE_CACHE: dict[str, tuple[float, list[dict[str, Any]]]] = {}
_GEOCODE_LOCK = asyncio.Lock()
_GEOCODE_LAST_REQUEST = 0.0
_GEOCODE_CACHE_TTL_SEC = 3600.0


@app.get("/api/geocode")
async def geocode_address(q: str = Query(min_length=3, max_length=120)) -> dict[str, Any]:
    """Search Navi Mumbai addresses via OSM Nominatim, on explicit user request only."""
    global _GEOCODE_LAST_REQUEST
    query = " ".join(q.strip().split())
    if len(query) < 3:
        raise HTTPException(status_code=422, detail="Enter at least 3 characters")
    cache_key = query.casefold()
    now = time.monotonic()
    cached = _GEOCODE_CACHE.get(cache_key)
    if cached and now - cached[0] < _GEOCODE_CACHE_TTL_SEC:
        return {"provider": "OpenStreetMap Nominatim", "cached": True, "results": cached[1]}

    async with _GEOCODE_LOCK:
        now = time.monotonic()
        cached = _GEOCODE_CACHE.get(cache_key)
        if cached and now - cached[0] < _GEOCODE_CACHE_TTL_SEC:
            return {"provider": "OpenStreetMap Nominatim", "cached": True, "results": cached[1]}
        wait_sec = max(0.0, 1.05 - (now - _GEOCODE_LAST_REQUEST))
        if wait_sec:
            await asyncio.sleep(wait_sec)
        params = {
            "q": f"{query}, Navi Mumbai, Maharashtra, India",
            "format": "jsonv2",
            "addressdetails": 1,
            "limit": 5,
            "countrycodes": "in",
            "viewbox": "72.965,19.175,73.130,18.950",
            "bounded": 1,
        }
        try:
            async with httpx.AsyncClient(
                timeout=10.0,
                headers={
                    "User-Agent": "QuickCartLocalDemo/1.0 (http://localhost:8000)",
                    "Referer": "http://localhost:8000/",
                },
            ) as client:
                response = await client.get("https://nominatim.openstreetmap.org/search", params=params)
                _GEOCODE_LAST_REQUEST = time.monotonic()
                response.raise_for_status()
                raw_results = response.json()
        except httpx.HTTPStatusError as exc:
            status = 503 if exc.response.status_code in (403, 429) else 502
            raise HTTPException(status_code=status, detail="OpenStreetMap address search is temporarily unavailable") from exc
        except (httpx.HTTPError, ValueError) as exc:
            raise HTTPException(status_code=502, detail="Could not reach OpenStreetMap address search") from exc

        results = []
        for item in raw_results:
            try:
                lat, lon = float(item["lat"]), float(item["lon"])
            except (KeyError, TypeError, ValueError):
                continue
            cell = latlon_to_h3(lat, lon)
            results.append({
                "label": item.get("display_name", "Navi Mumbai location"),
                "lat": lat,
                "lon": lon,
                "h3_index": cell,
                "h3_center": h3_cell_center(cell),
                "resolution": H3_RESOLUTION,
                "osm_type": item.get("type", "location"),
            })
        _GEOCODE_CACHE[cache_key] = (time.monotonic(), results)
        if len(_GEOCODE_CACHE) > 200:
            cutoff = time.monotonic() - _GEOCODE_CACHE_TTL_SEC
            for key, (stamp, _) in list(_GEOCODE_CACHE.items()):
                if stamp < cutoff:
                    _GEOCODE_CACHE.pop(key, None)
        return {"provider": "OpenStreetMap Nominatim", "cached": False, "results": results}


@app.get("/api/geo/map")
def get_geo_map(
    lat: float = Query(19.077, ge=-90, le=90),
    lon: float = Query(72.998, ge=-180, le=180),
) -> dict[str, Any]:
    """Return store H3 cells and the selected delivery cell for the OSM map."""
    if not state.stores:
        state.load_assets()
    cells: dict[str, dict[str, Any]] = {}
    stores = []
    for store in state.stores:
        cell = store.get("h3_index") or latlon_to_h3(float(store["lat"]), float(store["lon"]))
        cells.setdefault(cell, {"h3_index": cell, "center": h3_cell_center(cell), "boundary": h3_to_boundary(cell), "store_ids": []})
        cells[cell]["store_ids"].append(store["store_id"])
        stores.append({
            "store_id": store["store_id"],
            "store_name": store["store_name"],
            "lat": float(store["lat"]),
            "lon": float(store["lon"]),
            "h3_index": cell,
        })
    customer_cell = latlon_to_h3(lat, lon)
    return {
        "resolution": H3_RESOLUTION,
        "customer": {"lat": lat, "lon": lon, "h3_index": customer_cell, "center": h3_cell_center(customer_cell), "boundary": h3_to_boundary(customer_cell)},
        "stores": stores,
        "cells": list(cells.values()),
    }

@app.get("/api/health")
def health() -> dict:
    return {"status": "ok", "stores": len(state.stores), "products": len(state.products)}


@app.get("/api/stores")
def list_stores() -> list[dict]:
    if not state.stores:
        state.load_assets()
    return state.stores


@app.get("/api/catalogue")
def search_catalogue(
    q: str = "",
    department: str = "",
    lat: float = 19.077,
    lon: float = 72.998,
    limit: int = Query(default=48, le=200),
) -> dict:
    if not state.stores:
        state.load_assets()
    nearest = min(state.stores, key=lambda s: haversine_km(lat, lon, s["lat"], s["lon"]))
    inv_map = state.redis.hgetall(f"inv:{nearest['store_id']}")

    ql = q.strip().lower()
    dl = department.strip().lower()
    items = []
    for p in state.products:
        if dl and p["department"].lower() != dl:
            continue
        if ql and ql not in p["product_name"].lower() and ql not in p["aisle"].lower() and ql != str(p["sku"]):
            continue
        stock = int(inv_map.get(str(p["sku"]), 0))
        items.append({**p, "stock_at_nearest": stock})
        if len(items) >= limit:
            break

    depts = sorted({p["department"] for p in state.products})
    return {"nearest_store": nearest, "departments": depts, "items": items}


@app.get("/api/recommendations")
def get_recommendations(skus: str = "") -> dict:
    """Stretch goal: Frequently Bought Together recommendations from mined order history."""
    if not skus.strip():
        return {"recommendations": []}
    cart_skus = [int(s) for s in skus.split(",") if s.strip().isdigit()]
    cart_set = set(cart_skus)
    raw_map = state.redis.hmget("recs:sku", [str(s) for s in cart_skus])
    agg: dict[int, dict] = {}
    for raw in raw_map:
        if not raw:
            continue
        for rec in json.loads(raw):
            r_sku = int(rec["sku"])
            if r_sku in cart_set:
                continue
            if r_sku not in agg or rec["lift"] > agg[r_sku]["lift"]:
                agg[r_sku] = rec
    ranked = sorted(agg.values(), key=lambda x: (x["co_count"], x["lift"]), reverse=True)[:6]
    return {"recommendations": ranked}


@app.post("/api/eta")
def estimate_eta(req: EtaRequest) -> dict:
    """Real-time AI delivery-time prediction shown at checkout."""
    if not req.items:
        raise HTTPException(status_code=400, detail="Cart is empty")
    routing = _route_store_and_rider(req.lat, req.lon, req.items)
    cart_val = sum(
        state.product_map.get(it.sku, {}).get("unit_price", 50.0) * it.qty for it in req.items
    )
    eta_sec, ai_ms = _score_eta_seconds(
        req.lat,
        req.lon,
        routing["chosen_store"],
        routing["rider_distance_km"],
        req.items,
        cart_val,
    )
    return {
        "eta_seconds": eta_sec,
        "eta_minutes": round(eta_sec / 60.0, 1),
        "ai_latency_ms": ai_ms,
        "nearest_store_id": routing["nearest_store"]["store_id"],
        "assigned_store": routing["chosen_store"],
        "rerouted": routing["rerouted"],
        "reroute_reason": routing["reroute_reason"],
        "store_distance_km": routing["store_distance_km"],
        "assigned_rider": routing["chosen_rider"],
        "rider_distance_km": routing["rider_distance_km"],
    }


@app.post("/api/orders")
async def place_order(req: CreateOrderRequest) -> dict:
    """Check live stock, route to nearest stocked store, assign nearest free rider, and publish to Kafka."""
    if not req.items:
        raise HTTPException(status_code=400, detail="Cart cannot be empty")

    routing = _route_store_and_rider(req.lat, req.lon, req.items)
    store = routing["chosen_store"]
    rider = routing["chosen_rider"]
    cart_val = round(
        sum(state.product_map.get(it.sku, {}).get("unit_price", 50.0) * it.qty for it in req.items),
        2,
    )
    eta_sec, ai_ms = _score_eta_seconds(
        req.lat, req.lon, store, routing["rider_distance_km"], req.items, cart_val
    )

    now_dt = datetime.now(timezone.utc)
    now_ms = int(now_dt.timestamp() * 1000)
    now_iso = now_dt.isoformat()
    order_id = f"QC-{now_ms}-{uuid.uuid4().hex[:5].upper()}"
    demo = state.redis.hgetall("demo:state")
    rain_mode = demo.get("rain_mode", "0") == "1"

    # Reserve rider immediately in Redis
    rider["status"] = "assigned"
    rider["assigned_order_id"] = order_id
    state.redis.hset("riders:state", rider["rider_id"], json.dumps(rider))
    state.redis.srem("riders:available", rider["rider_id"])

    order_payload = {
        "order_id": order_id,
        "customer_id": req.customer_id,
        "customer_name": req.customer_name,
        "store_id": store["store_id"],
        "nearest_store_id": routing["nearest_store"]["store_id"],
        "rerouted": routing["rerouted"],
        "reroute_reason": routing["reroute_reason"],
        "rider_id": rider["rider_id"],
        "items": [{"sku": i.sku, "qty": i.qty} for i in req.items],
        "cart_value": cart_val,
        "lat": req.lat,
        "lon": req.lon,
        "h3_index": latlon_to_h3(req.lat, req.lon),
        "eta_seconds": eta_sec,
        "ai_latency_ms": ai_ms,
        "status": "placed",
        "timestamp": now_iso,
        "event_epoch_ms": now_ms,
        "weather_condition": demo.get("weather_condition", "clear"),
        "rainfall_mm": float(demo.get("rainfall_mm", "0.4")),
        "weather_flag": 1 if rain_mode else 0,
        "festival_flag": int(demo.get("festival_flag", "0")),
    }

    state.producer.produce(
        TOPIC_ORDER_EVENTS, key=store["store_id"], value=orjson.dumps(order_payload)
    )
    for it in req.items:
        inv_ev = {
            "event_id": uuid.uuid4().hex[:12],
            "store_id": store["store_id"],
            "sku": it.sku,
            "qty_change": -it.qty,
            "reason": "sale",
            "order_id": order_id,
            "timestamp": now_iso,
            "event_epoch_ms": now_ms,
        }
        state.producer.produce(TOPIC_INVENTORY_EVENTS, key=store["store_id"], value=orjson.dumps(inv_ev))

    state.producer.flush(3)
    state.redis.incrby("metrics:produced_total", 1 + len(req.items))

    # Persist immediately for instant order tracking response
    state.redis.hset("orders:details", order_id, orjson.dumps(order_payload).decode("utf-8"))
    state.redis.zadd("orders:active", {order_id: now_ms})
    state.redis.publish(
        REDIS_PUBSUB_CHANNEL,
        orjson.dumps({"type": "order_status", "data": order_payload}).decode("utf-8"),
    )
    asyncio.create_task(_simulate_customer_order_lifecycle(dict(order_payload), dict(rider)))

    return order_payload


@app.get("/api/orders/{order_id}")
def get_order(order_id: str) -> dict:
    raw = state.redis.hget("orders:details", order_id)
    if not raw:
        raise HTTPException(status_code=404, detail="Order not found")
    order = json.loads(raw)
    rider_id = order.get("rider_id")
    if rider_id:
        r_raw = state.redis.hget("riders:state", rider_id)
        if r_raw:
            order["rider_live"] = json.loads(r_raw)
    return order


@app.get("/api/ops/overview")
def ops_overview() -> dict:
    """Return store stock heatmap, 5-min funnels, SLA timers, alerts, riders, and restock list."""
    if not state.stores:
        state.load_assets()
    r = state.redis
    now_ms = int(time.time() * 1000)
    bucket_5m = (now_ms // 300_000) * 300_000

    rain_skus = [p["sku"] for p in state.products if p.get("is_rain_surge")][:40]
    rain_sku_strs = [str(s) for s in rain_skus]

    store_cards = []
    for s in state.stores:
        sid = s["store_id"]
        inv_map = r.hgetall(f"inv:{sid}")
        qtys = [int(v) for v in inv_map.values()]
        low_cnt = sum(1 for q in qtys if 0 < q <= LOW_STOCK_THRESHOLD)
        out_cnt = sum(1 for q in qtys if q == 0)
        rain_qtys = [int(inv_map.get(sk, 0)) for sk in rain_sku_strs]
        rain_avg = round(sum(rain_qtys) / max(1, len(rain_qtys)), 1)
        funnel = r.hgetall(f"funnel:{sid}:{bucket_5m}")
        store_cards.append(
            {
                **s,
                "total_units": sum(qtys),
                "low_stock_skus": low_cnt,
                "stockout_skus": out_cnt,
                "rain_basket_avg_qty": rain_avg,
                "health_pct": round(max(0.0, 100.0 - (out_cnt * 1.5 + low_cnt * 0.4)), 1),
                "funnel_5m": {
                    "placed": int(funnel.get("placed", 0)),
                    "delivered": int(funnel.get("delivered", 0)),
                    "cancelled": int(funnel.get("cancelled", 0)),
                    "revenue": round(float(funnel.get("revenue", 0.0)), 2),
                },
            }
        )

    # Active SLA timers
    active_ids = r.zrange("orders:active", 0, 29, withscores=True)
    sla_timers = []
    sla_sec = int(r.hget("demo:state", "sla_seconds") or SLA_SECONDS)
    if active_ids:
        details = r.hmget("orders:details", [oid for oid, _ in active_ids])
        for (oid, placed_ms), raw_d in zip(active_ids, details):
            elapsed_sec = round((now_ms - placed_ms) / 1000.0, 1)
            info = json.loads(raw_d) if raw_d else {"order_id": oid, "store_id": "?"}
            sla_timers.append(
                {
                    "order_id": oid,
                    "store_id": info.get("store_id"),
                    "status": info.get("status", "placed"),
                    "cart_value": info.get("cart_value", 0),
                    "elapsed_sec": elapsed_sec,
                    "remaining_sec": round(sla_sec - elapsed_sec, 1),
                    "breached": elapsed_sec > sla_sec,
                    "rerouted": info.get("rerouted", False),
                }
            )

    alerts = [json.loads(a) for a in r.lrange("alerts:live", 0, 39)]
    riders = [json.loads(v) for v in r.hvals("riders:state")]
    restock_raw = r.get("restock:latest")
    restock = json.loads(restock_raw) if restock_raw else {"items": [], "total_skus_needing_restock": 0}

    return {
        "stores": store_cards,
        "sla_timers": sla_timers,
        "alerts": alerts,
        "riders": riders,
        "restock": restock,
        "demo_state": r.hgetall("demo:state"),
    }


@app.post("/api/demo/rain")
def trigger_rain_demo(req: RainDemoRequest) -> dict:
    """Activate or reset the 7 PM Heavy Rain Demo Story."""
    r = state.redis
    if req.enabled:
        r.hset(
            "demo:state",
            mapping={
                "rain_mode": "1",
                "rainfall_mm": "26.4",
                "weather_condition": "heavy_rain",
                "simulated_hour": "19",
                "target_stores": json.dumps(["STORE01", "STORE02"]),
            },
        )
        # Rapidly drain tea, snacks & bread in STORE01 and STORE02 via real Kafka inventory_events
        if req.drain_target_stores:
            rain_skus = [p["sku"] for p in state.products if p.get("is_rain_surge")][:35]
            now_ms = int(time.time() * 1000)
            now_iso = datetime.now(timezone.utc).isoformat()
            drained = 0
            for sid in ("STORE01", "STORE02"):
                inv_map = r.hgetall(f"inv:{sid}")
                for sku in rain_skus:
                    cur = int(inv_map.get(str(sku), 0))
                    if cur > 0:
                        inv_ev = {
                            "event_id": uuid.uuid4().hex[:12],
                            "store_id": sid,
                            "sku": sku,
                            "qty_change": -cur,
                            "reason": "sale",
                            "order_id": f"RAIN-SURGE-{sid}",
                            "timestamp": now_iso,
                            "event_epoch_ms": now_ms,
                        }
                        state.producer.produce(
                            TOPIC_INVENTORY_EVENTS, key=sid, value=orjson.dumps(inv_ev)
                        )
                        drained += 1
            state.producer.flush(3)
            r.incrby("metrics:produced_total", drained)
    else:
        r.hset(
            "demo:state",
            mapping={
                "rain_mode": "0",
                "rainfall_mm": "0.4",
                "weather_condition": "clear",
                "simulated_hour": "18",
            },
        )

    restock_items = compute_restock_list(REDIS_URL)
    demo_state = r.hgetall("demo:state")
    r.publish(
        REDIS_PUBSUB_CHANNEL,
        json.dumps({"type": "demo_state", "data": demo_state}),
    )
    return {
        "demo_state": demo_state,
        "restock_count": len(restock_items),
    }


@app.post("/api/demo/restock")
def trigger_restock(req: RestockActionRequest) -> dict:
    """Restock a specific store SKU or all CRITICAL restock items via Kafka inventory_events."""
    r = state.redis
    now_ms = int(time.time() * 1000)
    now_iso = datetime.now(timezone.utc).isoformat()
    events_sent = 0

    if req.restock_critical:
        raw = r.get("restock:latest")
        if raw:
            items = json.loads(raw).get("items", [])
            for it in items[:40]:
                ev = {
                    "event_id": uuid.uuid4().hex[:12],
                    "store_id": it["store_id"],
                    "sku": int(it["sku"]),
                    "qty_change": max(20, int(it["suggested_restock_qty"])),
                    "reason": "restock",
                    "order_id": "",
                    "timestamp": now_iso,
                    "event_epoch_ms": now_ms,
                }
                state.producer.produce(TOPIC_INVENTORY_EVENTS, key=it["store_id"], value=orjson.dumps(ev))
                events_sent += 1
    elif req.store_id and req.sku is not None:
        ev = {
            "event_id": uuid.uuid4().hex[:12],
            "store_id": req.store_id,
            "sku": req.sku,
            "qty_change": req.qty,
            "reason": "restock",
            "order_id": "",
            "timestamp": now_iso,
            "event_epoch_ms": now_ms,
        }
        state.producer.produce(TOPIC_INVENTORY_EVENTS, key=req.store_id, value=orjson.dumps(ev))
        events_sent = 1

    state.producer.flush(3)
    if events_sent:
        r.incrby("metrics:produced_total", events_sent)
    return {"restock_events_published": events_sent}


@app.post("/api/demo/sla_breach_test")
def trigger_sla_breach_test() -> dict:
    """Inject a stalled order older than 10 minutes into Kafka to verify real-time SLA breach alerting."""
    now_ms = int(time.time() * 1000)
    old_ms = now_ms - (625 * 1000)
    old_iso = datetime.fromtimestamp(old_ms / 1000.0, tz=timezone.utc).isoformat()
    oid = f"SLA-TEST-{uuid.uuid4().hex[:6].upper()}"
    store = state.stores[0] if state.stores else {"store_id": "STORE01", "lat": 19.077, "lon": 72.998}
    payload = {
        "order_id": oid,
        "customer_id": "CUST-SLA-TEST",
        "customer_name": "SLA Test Customer",
        "store_id": store["store_id"],
        "items": [{"sku": 1, "qty": 1}],
        "cart_value": 120.0,
        "lat": store["lat"] + 0.005,
        "lon": store["lon"] + 0.005,
        "h3_index": latlon_to_h3(store["lat"] + 0.005, store["lon"] + 0.005),
        "status": "placed",
        "timestamp": old_iso,
        "event_epoch_ms": old_ms,
        "weather_condition": "heavy_rain",
        "rainfall_mm": 22.0,
        "weather_flag": 1,
        "festival_flag": 0,
    }
    state.producer.produce(TOPIC_ORDER_EVENTS, key=store["store_id"], value=orjson.dumps(payload))
    state.producer.flush(3)
    return {"injected_order_id": oid, "age_seconds": 625}


@app.post("/api/demo/simulator")
def control_simulator(req: SimulatorControlRequest) -> dict:
    """Dynamically change live simulator rate_eps or pause/resume state."""
    updates: dict[str, str] = {}
    if req.rate_eps is not None:
        updates["rate_eps"] = str(max(1, min(15000, req.rate_eps)))
    if req.paused is not None:
        updates["paused"] = "1" if req.paused else "0"
    if updates:
        state.redis.hset("sim:control", mapping=updates)
    return {"sim_control": state.redis.hgetall("sim:control")}


def _beacon_metrics(snapshot: dict[str, Any]) -> dict[str, Any]:
    topics = snapshot.get("kafka_topic_partitions", {})
    simulator_rate = round(float(snapshot.get("simulator_eps", 0)))
    return {
        "sim_eps": simulator_rate,
        "kafka_eps": (
            round(float(snapshot.get("kafka_eps", 0)))
            if snapshot.get("kafka_eps_status") == "ready"
            else 0
        ),
        "partitions": int(topics.get(TOPIC_ORDER_EVENTS, 0)),
        "stream_eps": round(float(snapshot.get("stream_worker_eps", 0))),
        "lag": int(snapshot.get("consumer_lag", 0)),
        "hot_writes_ps": round(float(snapshot.get("hot_store_writes_ps", 0))),
        "ai_scored_ps": float(snapshot.get("ai_scored_ps", 0)),
        "ai_p95_ms": float(snapshot.get("ai_p95_ms", 0)),
        "e2e_p95_ms": float(snapshot.get("e2e_p95_ms", 0)),
        "ws_clients": int(snapshot.get("ws_clients", 0)),
        "gold_rows": int(snapshot.get("gold_rows", 0)),
        "dq_checks": int(snapshot.get("dq_checks", 0)),
        "produced_total": int(snapshot.get("produced_total", 0)),
        "processed_total": int(snapshot.get("consumed_total", 0)),
    }


async def _saarthi_beacon_loop() -> None:
    global _saarthi_beacon_status
    while _saarthi_beacon_active and _saarthi_beacon_key:
        try:
            payload = {
                "action": "hack_beacon",
                "hack": 1,
                "team": 3,
                "key": _saarthi_beacon_key,
                "m": _beacon_metrics(_compute_telemetry()),
            }
            response = await asyncio.to_thread(
                httpx.post,
                _SAARTHI_URL,
                headers={
                    "apikey": _SAARTHI_PUBLISHABLE_KEY,
                    "Content-Type": "application/json",
                },
                json=payload,
                timeout=5.0,
            )
            response.raise_for_status()
            _saarthi_beacon_status.update(
                active=True,
                last_sent_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                last_result=f"Saarthi accepted the beacon (HTTP {response.status_code}).",
            )
        except asyncio.CancelledError:
            raise
        except httpx.HTTPStatusError as exc:
            _saarthi_beacon_status.update(
                active=True, last_sent_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                last_result=f"Saarthi returned HTTP {exc.response.status_code}. Check the beacon key and team access.",
            )
        except Exception as exc:
            logger.warning("Saarthi beacon send failed (%s)", type(exc).__name__)
            _saarthi_beacon_status.update(
                active=True, last_sent_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                last_result=f"Beacon send failed ({type(exc).__name__}). Check network access.",
            )
        await asyncio.sleep(10)
    _saarthi_beacon_status["active"] = False


@app.get("/api/saarthi/beacon")
def get_saarthi_beacon_status() -> dict[str, Any]:
    return dict(_saarthi_beacon_status)


@app.post("/api/saarthi/beacon/start")
async def start_saarthi_beacon(req: SaarthiBeaconRequest) -> dict[str, str]:
    global _saarthi_beacon_key, _saarthi_beacon_active, _saarthi_beacon_task, _saarthi_beacon_status
    _saarthi_beacon_key = req.key.strip()
    if not _saarthi_beacon_key:
        raise HTTPException(status_code=422, detail="Enter your Saarthi beacon key")
    if _saarthi_beacon_task and not _saarthi_beacon_task.done():
        _saarthi_beacon_task.cancel()
    _saarthi_beacon_active = True
    _saarthi_beacon_status = {
        "active": True, "last_sent_at": None, "last_result": "Beacon sender started; sending the first payload now."
    }
    _saarthi_beacon_task = asyncio.create_task(_saarthi_beacon_loop())
    return {"message": "Connected. Sending live metrics every 10 seconds."}


@app.post("/api/saarthi/beacon/stop")
async def stop_saarthi_beacon() -> dict[str, str]:
    global _saarthi_beacon_key, _saarthi_beacon_active, _saarthi_beacon_task, _saarthi_beacon_status
    _saarthi_beacon_active = False
    _saarthi_beacon_key = None
    if _saarthi_beacon_task and not _saarthi_beacon_task.done():
        _saarthi_beacon_task.cancel()
    _saarthi_beacon_task = None
    _saarthi_beacon_status = {"active": False, "last_sent_at": None, "last_result": "Sending stopped. The key was cleared from memory."}
    return {"message": "Stopped sending and cleared the beacon key from memory."}


@app.get("/api/telemetry")
def get_telemetry() -> dict:
    return _compute_telemetry()


@app.get("/api/analytics/gold")
def get_gold_analytics() -> dict:
    """Return daily Gold Parquet tables (orders/revenue by store & hour, stockout rate, SLA adherence)."""
    dq_path = GOLD_DIR / "data_quality_report.json"
    dq = json.loads(dq_path.read_text(encoding="utf-8")) if dq_path.exists() else {}

    hourly_dir = GOLD_DIR / "store_hourly_metrics"
    stock_dir = GOLD_DIR / "stockout_rate"
    sla_dir = GOLD_DIR / "sla_adherence"

    if not hourly_dir.exists():
        return {"ready": False, "data_quality": dq}

    hourly_df = pd.read_parquet(hourly_dir)
    stock_df = pd.read_parquet(stock_dir)
    sla_df = pd.read_parquet(sla_dir)

    by_hour = (
        hourly_df.groupby("hour", as_index=False)
        .agg({"total_orders": "sum", "revenue": "sum"})
        .sort_values("hour")
        .to_dict(orient="records")
    )
    store_sla = sla_df.groupby("store_id", as_index=False).agg(
        completed_orders=("completed_orders", "sum"),
        sla_met_orders=("sla_met_orders", "sum"),
        weighted_delivery_sec=("avg_delivery_sec", lambda v: float((v * sla_df.loc[v.index, "completed_orders"]).sum())),
    )
    store_sla["avg_delivery_sec"] = (store_sla["weighted_delivery_sec"] / store_sla["completed_orders"].clip(lower=1)).round(1)
    store_sla["sla_adherence_pct"] = (store_sla["sla_met_orders"] / store_sla["completed_orders"].clip(lower=1) * 100).round(2)
    stock_df["uncovered_units"] = (stock_df["units_sold"] - stock_df["units_restocked"]).clip(lower=0)
    store_stock = stock_df.groupby("store_id", as_index=False).agg(
        units_sold=("units_sold", "sum"),
        uncovered_units=("uncovered_units", "sum"),
    )
    store_stock["stockout_risk_pct"] = (store_stock["uncovered_units"] / store_stock["units_sold"].clip(lower=1) * 100).round(2)
    by_store = (
        hourly_df.groupby("store_id", as_index=False)
        .agg({"total_orders": "sum", "delivered_orders": "sum", "cancelled_orders": "sum", "revenue": "sum"})
        .merge(store_sla[["store_id", "sla_adherence_pct", "avg_delivery_sec"]], on="store_id", how="left")
        .merge(store_stock[["store_id", "stockout_risk_pct", "units_sold"]], on="store_id", how="left")
        .round(2)
        .sort_values("revenue", ascending=False)
        .to_dict(orient="records")
    )

    return {
        "ready": True,
        "data_quality": dq,
        "kpis": {
            "total_historical_orders": int(hourly_df["total_orders"].sum()),
            "total_revenue": round(float(hourly_df["revenue"].sum()), 2),
            "avg_sla_adherence_pct": round(float(sla_df["sla_met_orders"].sum() / max(1, sla_df["completed_orders"].sum()) * 100.0), 2),
            "avg_stockout_risk_pct": round(float(stock_df["uncovered_units"].sum() / max(1, stock_df["units_sold"].sum()) * 100.0), 2),
        },
        "by_hour": by_hour,
        "by_store": by_store,
    }


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    await state.ws_manager.connect(ws)
    try:
        # Push initial snapshot immediately on connect
        await ws.send_text(
            orjson.dumps({"type": "telemetry", "data": _compute_telemetry()}).decode("utf-8")
        )
        while True:
            # Keep connection alive; handle ping/pong messages cleanly
            await ws.receive_text()
    except WebSocketDisconnect:
        state.ws_manager.disconnect(ws)
    except Exception:
        state.ws_manager.disconnect(ws)


if FRONTEND_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(FRONTEND_DIR)), name="static")


@app.get("/")
def serve_index() -> FileResponse:
    return FileResponse(str(FRONTEND_DIR / "index.html"))






@app.get("/readme")
def serve_readme() -> FileResponse:
    return FileResponse(str(BASE_DIR / "README.md"), media_type="text/markdown")
