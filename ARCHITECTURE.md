# QuickCart ? Real-Time Grocery Delivery Architecture

## System architecture

```mermaid
flowchart LR
    SIM["Python simulator + Faker + H3"] -->|orders, inventory, rider GPS| KAFKA["Kafka KRaft ? 3 brokers ? 6 partitions ? RF 3"]
    KAFKA --> SW["Stream ETL ? 3 consumer workers"]
    KAFKA --> BR["Bronze Parquet sink"]
    SW --> REDIS["Redis ? live stock, riders, orders, alerts, telemetry"]
    BR --> SPARK["Batch ETL ? PySpark, with local Windows fallback"]
    SPARK --> LAKE["Bronze ? Silver ? Gold Parquet"]
    LAKE --> FORECAST["4-hour SKU demand and restock forecast"]
    FORECAST --> REDIS
    REDIS --> API["FastAPI ? stock-aware orders, ETA, operations"]
    API --> KAFKA
    REDIS --> WS["Redis Pub/Sub ? WebSocket"]
    WS --> UI["Customer app ? store operations ? analytics"]
    API --> UI
    OSM["OpenStreetMap search and tiles"] --> UI
    API --> H3["H3 resolution 8 indexing"]
    H3 --> UI
```

## Required behavior

- **Ingestion:** the simulator publishes order, inventory, and rider-location events to Kafka. Event coordinates and H3 cell IDs come from the same latitude/longitude pair.
- **Streaming:** three workers consume the shared Kafka group and update inventory, rider GPS, five-minute store funnels, order state, SLA timers, alerts, and lag/latency telemetry in Redis.
- **Order routing:** checkout checks stock at the closest store, reroutes to the closest store with every SKU available, and assigns a free rider. If no rider is free, checkout returns a retryable conflict instead of assigning a busy rider.
- **Real-time AI:** the ETA model is trained from the order history and scores the selected store, rider distance, basket, time, weather, and store load.
- **Batch:** the Bronze sink writes live Parquet partitions. Batch ETL produces Silver-cleaned orders and inventory plus Gold hourly store metrics, stockout risk, and SLA adherence. Windows without PySpark can run the included Pandas local implementation; installed PySpark takes precedence.
- **Forecasting:** the demand model predicts each store/SKU's next-four-hour demand and publishes prioritized restock recommendations to Redis.
- **Frontend:** the customer view supports OSM/Nominatim address search, a live catalogue, stock-checked checkout, ETA, recommendations, delivery tracking, and H3 cells. Store operations shows live stock, riders, alerts, SLA timers, and restock actions. Analytics reads Gold Parquet outputs.
- **Resilience:** Kafka topics use replication factor 3 and `min.insync.replicas=2`. `scripts/test_failover_windows.py` checks broker 3 outage and recovery on Windows; `scripts/test_failover.py` is the Linux helper.

## Demo-data notes

Store coordinates are approximate simulated Navi Mumbai neighborhood points. Historical QuickCart store assignments are matched to the nearest demo store using each order's coordinates; customer, rider, inventory, weather, and festival fields remain synthetic or illustrative. Do not present demo locations or model outputs as verified real-world observations.

The benchmark target is **5,000 combined events per second for 10 minutes**, end-to-end p95 below 3 seconds, and ETA scoring p95 below 500 ms. Run the benchmark to measure these targets on the host; do not infer a pass from configuration or a shorter UI burst.
