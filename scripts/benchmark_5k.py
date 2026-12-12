"""Throughput and latency benchmark: verifies 5,000+ events/s, E2E p95 < 3s, AI p95 < 500ms."""

from __future__ import annotations

import argparse
import json
import math
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import redis

from backend.config import KAFKA_BOOTSTRAP_SERVERS, REDIS_URL
from backend.simulator import QuickCartSimulator


def _pct(vals: list[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(math.ceil((p / 100.0) * len(s))) - 1))
    return round(float(s[idx]), 2)


def run_producer_worker(worker_idx: int, duration_sec: int, target_eps: int) -> dict:
    sim = QuickCartSimulator(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, redis_url=REDIS_URL, target_eps=target_eps)
    state = {
        "rain_mode": False,
        "rainfall_mm": 0.4,
        "weather_condition": "clear",
        "festival_flag": 0,
        "target_stores": ["STORE01", "STORE02"],
    }
    ticks_per_sec = 25
    batch_target = max(1, round(target_eps * 0.72 / ticks_per_sec))
    tick_len = 1.0 / ticks_per_sec
    start = time.monotonic()
    emitted = 0
    while (time.monotonic() - start) < duration_sec:
        t_tick = time.monotonic()
        emitted += sim.emit_batch(batch_target, state)
        sleep_for = tick_len - (time.monotonic() - t_tick)
        if sleep_for > 0:
            time.sleep(sleep_for)
    sim.producer.flush(10)
    elapsed = time.monotonic() - start
    return {"worker": worker_idx, "emitted": emitted, "elapsed_sec": round(elapsed, 2), "errors": sim.delivery_errors}


def run_benchmark(duration_sec: int = 600, threads: int = 3, target_eps: int = 5000) -> dict:
    per_thread_eps = math.ceil(target_eps / threads)
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    r.delete("metrics:e2e_latencies", "metrics:ai_latencies")
    consumed_before = int(r.get("metrics:consumed_total") or 0)

    planned_eps = threads * per_thread_eps
    print(f"Running {threads} producer threads (~{planned_eps} combined events/s) for {duration_sec}s...")
    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=threads) as pool:
        results = list(pool.map(lambda idx: run_producer_worker(idx, duration_sec, per_thread_eps), range(threads)))
    elapsed = time.monotonic() - t0
    total_emitted = sum(res["emitted"] for res in results)
    total_errors = sum(res["errors"] for res in results)
    produced_eps = round(total_emitted / elapsed, 1)

    # Wait briefly for tail drain
    drain_start = time.monotonic()
    while time.monotonic() - drain_start < 60.0:
        lag = int(r.get("metrics:consumer_lag") or 0)
        consumed_now = int(r.get("metrics:consumed_total") or 0)
        if consumed_now - consumed_before >= total_emitted and lag == 0:
            break
        time.sleep(0.25)

    consumed_after = int(r.get("metrics:consumed_total") or 0)
    consumed_delta = consumed_after - consumed_before
    e2e_vals = [float(x) for x in r.lrange("metrics:e2e_latencies", 0, 499)]

    # Benchmark 50 real-time AI ETA calls against live FastAPI service
    ai_latencies = []
    with httpx.Client(base_url="http://127.0.0.1:8000", timeout=5.0) as client:
        for _ in range(50):
            s_t0 = time.perf_counter()
            resp = client.post(
                "/api/eta",
                json={"lat": 19.077, "lon": 72.998, "items": [{"sku": 1, "qty": 1}, {"sku": 34, "qty": 1}]},
            )
            wall_ms = (time.perf_counter() - s_t0) * 1000.0
            if resp.status_code == 200:
                ai_latencies.append(wall_ms)

    report = {
        "duration_sec": round(elapsed, 2),
        "total_emitted": total_emitted,
        "consumed_delta": consumed_delta,
        "delivery_errors": total_errors,
        "combined_produced_eps": produced_eps,
        "e2e_p50_ms": _pct(e2e_vals, 50),
        "e2e_p95_ms": _pct(e2e_vals, 95),
        "ai_http_p50_ms": _pct(ai_latencies, 50),
        "ai_http_p95_ms": _pct(ai_latencies, 95),
        "targets_met": {
            "duration_ge_600s": elapsed >= 600.0,
            "all_events_consumed": consumed_delta >= total_emitted and int(r.get("metrics:consumer_lag") or 0) == 0,
            "e2e_samples_collected": len(e2e_vals) > 0,
            "ai_samples_collected": len(ai_latencies) > 0,
            "eps_ge_5000": produced_eps >= 5000.0,
            "e2e_p95_lt_3000ms": _pct(e2e_vals, 95) < 3000.0,
            "ai_p95_lt_500ms": _pct(ai_latencies, 95) < 500.0,
            "zero_producer_errors": total_errors == 0,
        },
    }
    print(json.dumps(report, indent=2))
    assert all(report["targets_met"].values()), f"Benchmark target missed: {report}"
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Measure the QuickCart 5,000 events/s, 10-minute target")
    parser.add_argument("--duration", type=int, default=600, help="Benchmark duration in seconds (rubric target: 600)")
    parser.add_argument("--threads", type=int, default=3)
    parser.add_argument("--target-eps", type=int, default=5000)
    args = parser.parse_args()
    run_benchmark(duration_sec=args.duration, threads=args.threads, target_eps=args.target_eps)
