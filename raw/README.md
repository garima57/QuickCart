# QuickCart hackathon dataset (validated package)

## Requirement coverage
- 20 dark stores: exactly 20 stores with coordinates and positive capacity.
- 2,000-SKU catalogue: exactly 2,000 distinct SKUs from the uploaded Instacart-derived catalogue.
- 60 days of order history: 2026-10-14 through 2026-12-12 inclusive.
- Weather and festival flags: both flags are joined onto every order event; supporting daily tables are included.
- Live stream schemas: order_event, inventory_event, and rider_location.

## Files
- stores_reference.csv: store_id, store_name, lat, lon, capacity.
- product_catalogue.csv: exactly 2,000 SKUs with aisle/department and estimated demo price.
- order_event.csv: order header, JSON items [(10749, 1)], cart value, customer/store, coordinates, status, timestamp, weather/festival flags. The synthetic QuickCart store assignment is matched to the nearest demo dark store using the event coordinates.
- order_items.csv: normalized order-item table for SQL and analytics.
- inventory_event.csv: store_id, sku, qty_change, reason, timestamp, order_id.
- rider_location.csv: synthetic rider GPS pings.
- weather_daily.csv: daily weather per store for all 60 days.
- festival_calendar.csv: 60-day illustrative festival/event calendar.
- aisles.csv and departments.csv: Instacart category references.

## Data provenance and limitations
Product names, aisle/department taxonomy, and basket patterns are derived from the uploaded Instacart Market Basket Analysis extract. Dark-store IDs/capacity, live inventory, prices, rider GPS, customer coordinates, operational statuses, timestamps, weather and festival flags are synthetic or derived for the demo. Prices are estimates, festival names are illustrative, and coordinates are approximate synthetic Navi Mumbai points, not verified addresses. Do not present simulated fields as real-world observations.

## Validation notes
Unlabelled orders without usable baskets were excluded. order_dow is aligned with reconstructed timestamps (Monday=0). Sales and damage qty_change are negative; restocks and returns are positive.
