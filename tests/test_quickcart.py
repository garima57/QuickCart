"""Unit and end-to-end integration tests for QuickCart pipeline components."""

from __future__ import annotations

import json

import httpx
import joblib
import pytest
import redis

from backend.config import GOLD_DIR, MODELS_DIR, REDIS_URL
from backend.geo import haversine_km, latlon_to_h3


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
