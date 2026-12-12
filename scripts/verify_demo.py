"""Verify 7 PM Heavy Rain Demo Story, SLA breach alerts, and Gold analytics API."""

from __future__ import annotations

import json
import time

import httpx


def main() -> None:
    c = httpx.Client(base_url="http://127.0.0.1:8000", timeout=15.0)
    rain = c.post("/api/demo/rain", json={"enabled": True, "drain_target_stores": True}).json()
    time.sleep(2.5)
    sla = c.post("/api/demo/sla_breach_test").json()
    time.sleep(2.5)
    ops = c.get("/api/ops/overview").json()
    gold = c.get("/api/analytics/gold").json()

    s1 = next(s for s in ops["stores"] if s["store_id"] == "STORE01")
    s2 = next(s for s in ops["stores"] if s["store_id"] == "STORE02")
    alert_types = sorted({a["type"] for a in ops["alerts"]})

    summary = {
        "rain_mode": rain["demo_state"]["rain_mode"],
        "restock_count": rain["restock_count"],
        "store01_stockouts": s1["stockout_skus"],
        "store02_stockouts": s2["stockout_skus"],
        "sla_injected_order": sla["injected_order_id"],
        "alerts_count": len(ops["alerts"]),
        "alert_types": alert_types,
        "gold_kpis": gold["kpis"],
    }
    print(json.dumps(summary, indent=2))
    assert summary["rain_mode"] == "1"
    assert summary["restock_count"] > 0
    assert summary["store01_stockouts"] > 0 and summary["store02_stockouts"] > 0
    assert "sla_breach" in alert_types
    assert "stockout" in alert_types or "low_stock" in alert_types

    # Reset rain mode & restock critical items cleanly
    c.post("/api/demo/restock", json={"restock_critical": True})
    c.post("/api/demo/rain", json={"enabled": False, "drain_target_stores": False})


if __name__ == "__main__":
    main()
