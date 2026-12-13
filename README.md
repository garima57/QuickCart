# QuickCart — Windows setup and runbook

This guide starts the provided QuickCart project from **Windows PowerShell**. It describes the implementation already in this folder: a FastAPI customer/store-ops app, Kafka event ingestion, Redis hot state, a Python simulator, a Parquet Bronze sink, model inference, and generated Gold analytics.

> **Important:** Use Windows 10/11, PowerShell, Python 3.11, Java 17, and Docker Desktop with its Linux container engine. Docker Desktop supplies Kafka and Redis; the application processes run in Windows Python. Run commands from this project root (`quickhai`). Do not paste the Saarthi beacon credentials from screenshots into this project or share them publicly.

## 1. What the demo does

1. The simulator creates order, inventory, and rider-location events.
2. Kafka distributes them across three brokers and six partitions per topic.
3. Three stream workers update Redis stock, order funnels, rider state, SLA timers, alerts, and telemetry.
4. The bronze sink writes live events to date-partitioned Parquet.
5. FastAPI serves the customer app, operations dashboard, ETA scoring, live WebSocket updates, and Gold analytics.
6. The rain demo increases demand for tea/snacks/bread, drains two stores, and produces low-stock/restock/SLA alerts.

Gold combines the validated 60-day history with any live Kafka events already written to Bronze. Silver deduplicates order status transitions to one final record per order and deduplicates live inventory rows by event ID. Delivery duration is estimated from mapped store/customer distance and conditions; stock pressure is a net sales-versus-restock proxy because the historical inventory file has no verified on-hand snapshots. These metrics are demo estimates, not observed commercial operations.

## 2. Requirements

Install these once:

- Python 3.11 (64-bit) from python.org; enable the Python launcher (`py`).
- Docker Desktop for Windows, started with **Linux containers** enabled.
- Java 17 JDK, required only when rerunning Spark batch ETL.
- At least 8 GB RAM recommended for Docker and the three Kafka brokers.

Check the command-line tools in PowerShell:

```powershell
py -3.11 --version
docker --version
docker compose version
java -version
```

Expected: Python reports `3.11.x`, Docker and Compose report version numbers, and Java reports version `17`. If you only want to start the live demo, Java is not needed; it is only needed for Step 7 batch ETL.

## 3. Open the project and create its Python environment

Open PowerShell and run:

```powershell
cd "$HOME\Downloads\Qkartetl\quickhai"
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Expected: the prompt begins with `(.venv)` and pip finishes without an error. If script activation is blocked in this PowerShell window, run this once in that window and activate again:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
```

This changes policy for the current PowerShell process only.

## 4. Start Kafka and Redis

From the project root:

```powershell
docker compose up -d
```

Wait until all four containers are healthy/running:

```powershell
docker compose ps
```

Expected services: `redis`, `kafka1`, `kafka2`, and `kafka3`, with state `Up`/`running`. If a service is still starting, wait a few seconds and repeat `docker compose ps`. To inspect a startup problem:

```powershell
docker compose logs --tail 100 kafka1 kafka2 kafka3 redis
```

The brokers expose `localhost:9092`, `localhost:9093`, and `localhost:9094`; Redis exposes `localhost:6379`, matching the project defaults.

## 5. Initialize the data and start the live application

Keep this PowerShell window open. With `(.venv)` active in the project root, initialize Kafka topics, Redis reference data, and the historical Bronze tables:

```powershell
python -m backend.kafka_admin
python -m backend.bootstrap_redis
python -c "import json,redis; from backend.config import MODELS_DIR,REDIS_URL; r=redis.Redis.from_url(REDIS_URL,decode_responses=True); rules=json.loads((MODELS_DIR/'basket_rules.json').read_text(encoding='utf-8')); p=r.pipeline(); p.delete('recs:sku'); [p.hset('recs:sku',k,json.dumps(v)) for k,v in rules.items()]; p.execute(); print('Loaded basket rules:',len(rules))"
python -m backend.bronze_sink --seed-only
```

Expected results:

- Kafka admin logs a cluster summary with three brokers and the four event topics (`order_events`, `inventory_events`, `rider_locations`, `alerts`), each configured for six partitions.
- Redis bootstrap reports 20 stores, 2,000 products, and initial inventory/rider state.
- Bronze seeding prints row counts for the reference and history tables.

Start the app processes in a second PowerShell window from the same project root. Activate the environment there too:

```powershell
cd "$HOME\Downloads\Qkartetl\quickhai"
.\.venv\Scripts\Activate.ps1
$env:PYTHONPATH = (Get-Location).Path
$env:PYTHONUNBUFFERED = '1'
Start-Process -FilePath (Get-Command python).Source -ArgumentList @('-m','backend.stream_worker','--worker-id','worker-1') -RedirectStandardOutput 'worker-1.log' -RedirectStandardError 'worker-1.err.log' -WindowStyle Hidden
Start-Process -FilePath (Get-Command python).Source -ArgumentList @('-m','backend.stream_worker','--worker-id','worker-2') -RedirectStandardOutput 'worker-2.log' -RedirectStandardError 'worker-2.err.log' -WindowStyle Hidden
Start-Process -FilePath (Get-Command python).Source -ArgumentList @('-m','backend.stream_worker','--worker-id','worker-3') -RedirectStandardOutput 'worker-3.log' -RedirectStandardError 'worker-3.err.log' -WindowStyle Hidden
Start-Process -FilePath (Get-Command python).Source -ArgumentList @('-m','backend.bronze_sink') -RedirectStandardOutput 'bronze-sink.log' -RedirectStandardError 'bronze-sink.err.log' -WindowStyle Hidden
Start-Process -FilePath (Get-Command python).Source -ArgumentList @('-m','backend.simulator','--rate','40') -RedirectStandardOutput 'simulator.log' -RedirectStandardError 'simulator.err.log' -WindowStyle Hidden
python -m uvicorn backend.order_service:app --host 127.0.0.1 --port 8000
```

The last command stays in the foreground. Expected output includes Uvicorn startup and `Application startup complete`. Open [http://localhost:8000](http://localhost:8000) in a browser. The customer app and store-ops dashboard should load and begin receiving live updates.

Confirm API health from another PowerShell window:

```powershell
Invoke-RestMethod http://localhost:8000/api/health | ConvertTo-Json
```

Expected shape: `{"status":"ok","stores":20,"products":2000}`. Telemetry is available at `http://localhost:8000/api/telemetry`; values should become nonzero after the simulator and workers have run for a short time.

## 6. Run the rain and alert demo

In a third PowerShell window, activate the environment and run:

```powershell
cd "$HOME\Downloads\Qkartetl\quickhai"
.\.venv\Scripts\Activate.ps1
python scripts/verify_demo.py
```

Expected: a JSON summary showing `rain_mode: "1"`, a positive `restock_count`, stockouts in `STORE01` and `STORE02`, an injected SLA test order, and alert types including `sla_breach` and `stockout` or `low_stock`. The script resets rain mode and critical stock at the end. The same story can be triggered in the UI using **Trigger 7 PM Rain Demo**.

For a manual check, call:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8000/api/demo/rain -ContentType 'application/json' -Body '{"enabled":true,"drain_target_stores":true}' | ConvertTo-Json -Depth 8
```

Turn rain mode off after the demo:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8000/api/demo/rain -ContentType 'application/json' -Body '{"enabled":false,"drain_target_stores":false}' | ConvertTo-Json -Depth 8
```

## 7. Rerun the historical Bronze → Silver → Gold batch job (optional)

Regenerate Gold analytics after refreshing the Bronze seed. When PySpark is installed, the project runs the Spark ETL. On Windows without PySpark, the same command uses the local Pandas Parquet implementation so the dashboard can still be rebuilt. To install the optional Spark engine, install PySpark and a supported Java runtime first:

```powershell
pip install -r requirements-batch.txt
java -version
```

```powershell
java -version
python -m backend.batch_etl
Get-Content .\data\lakehouse\gold\data_quality_report.json
```

Expected: the ETL completes and writes `store_hourly_metrics`, `stockout_rate`, `sla_adherence`, and `data_quality_report.json` under `data\lakehouse\gold`. The report names the engine (`pyspark` or `pandas-local-fallback`). Counts change as live events are added. If optional Spark reports a missing Hadoop/`winutils.exe` error, install a matching Hadoop Windows utility or leave PySpark out of the environment to use the local fallback.

## 8. Useful API examples

```powershell
# Health and inventory
Invoke-RestMethod http://localhost:8000/api/health
Invoke-RestMethod http://localhost:8000/api/stores
Invoke-RestMethod 'http://localhost:8000/api/catalogue?q=tea&limit=5'

# Gold analytics
Invoke-RestMethod http://localhost:8000/api/analytics/gold | ConvertTo-Json -Depth 8

# Request an ETA (replace coordinates/items as desired)
$body = @{ lat = 19.077; lon = 72.998; items = @(@{ sku = 1; qty = 1 }) } | ConvertTo-Json -Depth 5
Invoke-RestMethod -Method Post -Uri http://localhost:8000/api/eta -ContentType 'application/json' -Body $body
```

## OpenStreetMap address search and H3 zones

- Store locations and simulated rider starts are approximate demo coordinates around Navi Mumbai neighborhoods, spread across the service area rather than representing verified QuickCart premises. Rider pings move locally around their assigned demo store. Customer demo coordinates are sampled near those neighborhoods.
- The map uses Leaflet with OpenStreetMap standard raster tiles and displays the required OpenStreetMap contributor attribution. Tile use is for the interactive demo; do not bulk-download or prefetch tiles.
- Address lookup uses the public Nominatim search endpoint through `GET /api/geocode?q=Vashi%20Sector%2017`. It runs only after a user presses **Find address** (there is no keystroke autocomplete), scopes results to the Navi Mumbai service area, caches results for one hour, and serializes uncached requests to at most one per 1.05 seconds. The backend sends an app-identifying User-Agent and localhost Referer. Public Nominatim has limited shared capacity; for production or higher traffic, use a provider or instance intended for that volume.
- `GET /api/geo/map?lat=19.077&lon=72.998` returns store coordinates, each store H3 cell ID, center, and boundary, plus the selected delivery point with its H3 cell ID, center, and boundary. This follows H3 indexing `latlng_to_cell`, `cell_to_latlng`, and `cell_to_boundary`; the frontend draws the boundaries on the OSM map.
- The configured H3 resolution is 8 (`H3_RESOLUTION` in `backend/config.py`). Store and customer coordinates are converted with `h3.latlng_to_cell` via `backend.geo.latlon_to_h3`; those same IDs are attached to orders. Resolution 8 cells average about 0.737 km², so H3 is used as a local zone/index for grouping and map visualization, not as a street address or a routing engine. See the [H3 resolution table](https://github.com/uber/h3/blob/master/website/docs/library/restable.md).
- The project uses OpenStreetMap map data under the [OpenStreetMap attribution requirements](https://www.openstreetmap.org/copyright). Public service limits are described in the [Nominatim usage policy](https://operations.osmfoundation.org/policies/nominatim/) and [tile usage policy](https://operations.osmfoundation.org/policies/tiles/).
## 9. Shutdown and reset

Stop the foreground Uvicorn process with `Ctrl+C`. Stop the Python background processes from PowerShell:

```powershell
Get-CimInstance Win32_Process | Where-Object { $_.ProcessId -ne $PID -and $_.CommandLine -match 'backend\.(stream_worker|bronze_sink|simulator)' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
```

Stop Kafka and Redis containers:

```powershell
docker compose down
```

To also delete their persisted Docker volumes and reset Kafka/Redis state:

```powershell
docker compose down -v
```

The second command is destructive to the demo's Kafka/Redis container data. It does not delete the project CSV, model, or Parquet files.

## 10. Troubleshooting

- **Docker command cannot connect:** start Docker Desktop and wait for its engine to become ready.
- **Port 8000/6379/9092–9094 is occupied:** close the other service using that port or change the matching host port in `docker-compose.yml` and the corresponding application environment setting.
- **`NoBrokersAvailable` / Kafka connection error:** run `docker compose ps`, then `docker compose logs --tail 100 kafka1 kafka2 kafka3`; wait for Kafka to finish its first startup before initializing topics.
- **Redis connection refused:** confirm `redis` is running with `docker compose ps` and test `docker compose exec redis redis-cli ping` (expected `PONG`).
- **Module not found:** confirm `(.venv)` is active and rerun `pip install -r requirements.txt`.
- **API reports zero stores/products:** rerun `python -m backend.bootstrap_redis`, then restart Uvicorn.
- **No live events:** check the `worker-*.err.log`, `simulator.err.log`, and `bronze-sink.err.log` files in the project root.
- **Windows path / Spark error:** the live stack is native Windows Python plus Docker services; only the optional batch recomputation uses Spark. Keep the provided Gold data if you do not need to regenerate it.

## 11. Project map

- `backend/` — simulator, Kafka setup, stream workers, bronze sink, FastAPI, ETA and forecast logic.
- `frontend/` — customer experience and store-ops UI served by FastAPI.
- `raw/` — source CSVs and dataset validation/provenance notes.
- `models/` — trained ETA and demand artifacts plus basket recommendations.
- `data/lakehouse/` ? Bronze history and generated Silver/Gold Parquet outputs.
- `scripts/verify_demo.py` — rain, alert, and Gold API demo check.
- `scripts/benchmark_5k.py` — event throughput and latency benchmark (run only when the live stack is healthy; hardware affects results).
- `scripts/test_failover_windows.py` ? Windows Kafka broker outage and recovery check.
- `scripts/test_failover.py` ? Linux-only alternative using `pgrep`.

## 12. Targets and honest reporting

The assignment targets are 5,000 combined events/s for 10 minutes, end-to-end p95 below 3 seconds, AI scoring p95 below 500 ms, broker failure without lost data, and live telemetry. Run `python scripts/benchmark_5k.py --duration 600 --target-eps 5000` to measure the full load target on this computer. Run `python scripts/test_failover_windows.py` to check Kafka broker 3 outage and recovery on Windows. Report the observed `targets_met` and failover results; configuration alone does not prove a pass.






## 13. Saarthi Beacon

Open `http://localhost:8000`, choose **Saarthi Beacon**, enter the team beacon key, and select **Connect and send**. QuickCart sends one live metrics payload immediately and then every 10 seconds until you select **Stop sending**. The payload fields match the Saarthi beacon format (`sim_eps`, `kafka_eps`, `partitions`, `stream_eps`, `lag`, `hot_writes_ps`, `ai_scored_ps`, latency percentiles, WebSocket clients, Gold rows, data checks, and totals).

The beacon key is held in the running API process memory only. It is not saved to the browser or a project file and is cleared when the API restarts. The Supabase publishable `apikey` is sent as the request header; the entered team beacon key is sent in the JSON `key` field. Redis write rate is an estimate based on queued pipeline commands and stock adjustment calls. Kafka partitions are read from broker metadata, and `kafka_eps` is measured from broker log-end offset changes across the event topics with a five-second sampling interval. It reports zero during the initial sampling warm-up or if no broker sample is available.

Stop sending from the page when you are finished. The standard service start commands are in Section 5.

## Model versions

`backend.train_models` records each trained ETA and demand artifact in `models/model_registry.json` with an immutable artifact SHA-256 version, hashes of its raw training inputs, registration time, and evaluation metrics. Register the supplied artifacts without retraining or replacing them with:

```powershell
python -m backend.train_models --register-existing
```
