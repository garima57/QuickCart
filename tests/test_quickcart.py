"""Unit and end-to-end integration tests for QuickCart pipeline components."""

from __future__ import annotations

import json

import httpx
import joblib
import pytest
import redis

from backend.config import GOLD_DIR, MODELS_DIR, REDIS_URL
from backend.geo import haversine_km, latlon_to_h3
from backend.order_service import _active_worker_lag, _kafka_records_per_second
from backend.train_models import register_model_version


def test_model_registry_versions_artifact_by_content_hash(tmp_path):
    artifact = tmp_path / "model.joblib"
    training_data = tmp_path / "training.csv"
    registry = tmp_path / "registry.json"
    artifact.write_bytes(b"model artifact")
    training_data.write_bytes(b"training data")

    first_version = register_model_version(
        "eta", artifact, [training_data], {"mae_sec": 12.5}, registry
    )
    second_version = register_model_version(
        "eta", artifact, [training_data], {"mae_sec": 12.5}, registry
    )
    recorded = json.loads(registry.read_text(encoding="utf-8"))

    assert first_version == second_version
    assert first_version.startswith("sha256-")
    assert len(recorded["models"]["eta"]) == 1
    assert recorded["models"]["eta"][0]["training_data_sha256"]["training.csv"]


def test_kafka_rate_uses_offset_deltas():
    previous = {("orders", 0): 100, ("inventory", 0): 50}
    current = {("orders", 0): 130, ("inventory", 0): 70, ("orders", 1): 500}

    assert _kafka_records_per_second(previous, current, 2.0) == 25.0
    assert _kafka_records_per_second(None, current, 2.0) == 0.0
    assert _kafka_records_per_second(previous, current, 0.0) == 0.0
    assert _kafka_records_per_second(current, previous, 2.0) == 0.0


def test_consumer_lag_sums_only_active_worker_assignments():
    worker_lag = {"worker-1": "4", "worker-2": "6", "stale-worker": "99"}

    assert _active_worker_lag(worker_lag, {"worker-1", "worker-2"}) == 10


def test_haversine_and_h3():
    d = haversine_km(19.077, 72.998, 19.015, 72.965)
    assert 1.0 < d < 2.0
    cell = latlon_to_h3(19.077, 72.998)
    assert isinstance(cell, str) and len(cell) >= 10


def test_models_exist_and_fast():
    eta_art = joblib.load(MODELS_DIR / "eta_model.joblib")
    dem_art = joblib.load(MODELS_DIR / "demand_model.joblib")
    assert eta_art["r2"] > 0.9
    assert dem_art["mae_units"] < 5.0
    rules = json.loads((MODELS_DIR / "basket_rules.json").read_text(encoding="utf-8"))
    assert len(rules) > 1000


def test_gold_parquet_outputs():
    dq = json.loads((GOLD_DIR / "data_quality_report.json").read_text(encoding="utf-8"))
    assert dq["silver_orders"] > 18000
    assert dq["gold_store_hourly_rows"] > 100
    assert dq["gold_sla_rows"] > 100
    assert (GOLD_DIR / "store_hourly_metrics").exists()
    assert (GOLD_DIR / "stockout_rate").exists()
    assert (GOLD_DIR / "sla_adherence").exists()


def _live_server_available() -> bool:
    try:
        r = httpx.get("http://127.0.0.1:8000/api/health", timeout=1.5)
        return r.status_code == 200
    except Exception:
        return False


@pytest.mark.skipif(not _live_server_available(), reason="Live server not running on :8000")
def test_live_order_routing_reroute_eta_and_recommendations():
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    # 1. Verify basket recommendations (stretch goal)
    rec_resp = httpx.get("http://127.0.0.1:8000/api/recommendations?skus=1", timeout=3.0)
    assert rec_resp.status_code == 200
    assert len(rec_resp.json()["recommendations"]) > 0

    # 2. Ensure STORE01 has 0 of SKU 1 while STORE02 has >= 5, then place order near STORE01
    prev_s1 = r.hget("inv:STORE01", "1")
    r.hset("inv:STORE01", "1", "0")
    if int(r.hget("inv:STORE02", "1") or 0) < 5:
        r.hset("inv:STORE02", "1", "20")

    try:
        eta_resp = httpx.post(
            "http://127.0.0.1:8000/api/eta",
            json={"lat": 19.077, "lon": 72.998, "items": [{"sku": 1, "qty": 1}]},
            timeout=3.0,
        )
        assert eta_resp.status_code == 200
        eta_data = eta_resp.json()
        assert eta_data["rerouted"] is True
        assert eta_data["nearest_store_id"] == "STORE01"
        assert eta_data["assigned_store"]["store_id"] != "STORE01"
        assert eta_data["ai_latency_ms"] < 500.0

        ord_resp = httpx.post(
            "http://127.0.0.1:8000/api/orders",
            json={
                "customer_id": "CUST-TEST-RR",
                "customer_name": "Test Reroute",
                "lat": 19.077,
                "lon": 72.998,
                "items": [{"sku": 1, "qty": 1}],
            },
            timeout=5.0,
        )
        assert ord_resp.status_code == 200
        ord_data = ord_resp.json()
        assert ord_data["rerouted"] is True
        assert ord_data["rider_id"].startswith("RIDER")
    finally:
        if prev_s1 is not None:
            r.hset("inv:STORE01", "1", prev_s1)
