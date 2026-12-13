const state = {
  cart: new Map(),
  catalogue: [],
  stores: [],
  riders: [],
  activeOrder: null,
  rainMode: false,
  burstMode: false,
  ws: null,
  opsTimer: null,
  customerLocation: null,
  map: null,
  mapLayers: null,
  mapGeo: null,
  mapCustomerKey: null,
  mapViewKey: null,
  mapFrame: null,
  mapSizeTimer: null,
};

const $ = (id) => document.getElementById(id);

function getCustomerCoords() {
  if (state.customerLocation) return { lat: state.customerLocation.lat, lon: state.customerLocation.lon };
  const [lat, lon] = $("zone-select").value.split(",").map(Number);
  return { lat, lon };
}

async function api(url, opts = {}) {
  const res = await fetch(url, {
    headers: { "Content-Type": "application/json" },
    ...opts,
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ detail: res.statusText }));
    throw new Error(typeof err.detail === "string" ? err.detail : JSON.stringify(err.detail));
  }
  return res.json();
}

function connectWebSocket() {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const ws = new WebSocket(`${proto}//${location.host}/ws`);
  state.ws = ws;

  ws.onopen = () => {
    $("ws-status").textContent = "LIVE / WEBSOCKET";
    setInterval(() => {
      if (ws.readyState === WebSocket.OPEN) ws.send("ping");
    }, 15000);
  };

  ws.onclose = () => {
    $("ws-status").textContent = "Reconnecting...";
    setTimeout(connectWebSocket, 1500);
  };

  ws.onmessage = (ev) => {
    const msg = JSON.parse(ev.data);
    if (msg.type === "telemetry") {
      renderTelemetry(msg.data);
    } else if (msg.type === "alert") {
      prependAlert(msg.data);
    } else if (msg.type === "order_status") {
      if (state.activeOrder && msg.data.order_id === state.activeOrder.order_id) {
        state.activeOrder = msg.data;
        renderOrderTracker();
      }
      if (document.querySelector('[data-tab="ops"]').classList.contains("active")) {
        loadOpsOverview();
      }
    } else if (msg.type === "riders_batch") {
      for (const r of msg.data) {
        const idx = state.riders.findIndex((x) => x.rider_id === r.rider_id);
        if (idx >= 0) state.riders[idx] = r;
        else state.riders.push(r);
      }
      if (!state.mapFrame) state.mapFrame = requestAnimationFrame(() => { state.mapFrame = null; drawNaviMap(); });
    } else if (msg.type === "restock_update") {
      renderRestockTable(msg.data);
    } else if (msg.type === "demo_state") {
      syncDemoState(msg.data);
    }
  };
}

function syncDemoState(demo) {
  if (!demo) return;
  state.rainMode = demo.rain_mode === "1";
  $("rain-banner").classList.toggle("hidden", !state.rainMode);
  const btn = $("btn-rain");
  btn.classList.toggle("active", state.rainMode);
  btn.textContent = state.rainMode ? "Reset rain demo" : "Start rain demo";
}

function renderTelemetry(t) {
  $("m-eps").textContent = `${Math.round(t.simulator_eps)} / ${Math.round(t.stream_worker_eps)}`;
  $("m-lag").textContent = t.consumer_lag.toLocaleString();
  $("m-e2e").textContent = t.e2e_sample_count ? `${t.e2e_p95_ms} ms` : "-- ms";
  $("m-ai").textContent = t.ai_sample_count ? `${t.ai_p95_ms} ms` : "-- ms";
  const workers = (t.active_workers || []).length;
  const brokers = (t.kafka_brokers || []).length;
  $("m-infra").textContent = `${workers}W / ${brokers}B`;
  if (t.demo_state) syncDemoState(t.demo_state);
  renderSaarthiPreview(t);
}

async function loadCatalogue() {
  const { lat, lon } = getCustomerCoords();
  const q = encodeURIComponent($("search-input").value);
  const dept = encodeURIComponent($("dept-select").value);
  const data = await api(`/api/catalogue?q=${q}&department=${dept}&lat=${lat}&lon=${lon}&limit=60`);
  state.catalogue = data.items;
  $("nearest-store-label").textContent = `Nearest dark store: ${data.nearest_store.store_id} (${data.nearest_store.store_name})`;

  const deptSel = $("dept-select");
  if (deptSel.options.length <= 1) {
    for (const d of data.departments) {
      const opt = document.createElement("option");
      opt.value = d;
      opt.textContent = d;
      deptSel.appendChild(opt);
    }
  }
  renderCatalogue();
}

function renderCatalogue() {
  const grid = $("catalogue-grid");
  grid.innerHTML = "";
  for (const p of state.catalogue) {
    const stockClass = p.stock_at_nearest === 0 ? "stock-out" : p.stock_at_nearest <= 5 ? "stock-low" : "stock-ok";
    const card = document.createElement("div");
    card.className = "prod-card";
    card.innerHTML = `
      <div>
        <div class="prod-name">${p.product_name}</div>
        <div class="prod-meta">${p.department} / ${p.aisle} ${p.is_rain_surge ? " / RAIN SURGE" : ""}</div>
      </div>
      <div class="prod-bottom">
        <div>
          <strong>\u20B9${p.unit_price}</strong>
          <span class="stock-tag ${stockClass}">${p.stock_at_nearest} in nearest</span>
        </div>
        <button class="btn btn-primary btn-sm">+ Add</button>
      </div>
    `;
    card.querySelector("button").onclick = () => addToCart(p);
    grid.appendChild(card);
  }
}

function addToCart(prod) {
  const existing = state.cart.get(prod.sku);
  if (existing) existing.qty += 1;
  else state.cart.set(prod.sku, { ...prod, qty: 1 });
  renderCart();
}

async function renderCart() {
  const box = $("cart-items");
  const items = Array.from(state.cart.values());
  $("btn-place-order").disabled = items.length === 0;

  if (items.length === 0) {
    box.innerHTML = `<p class="muted">Cart is empty. Add items from the left to see live AI ETA and basket recommendations.</p>`;
    $("cart-total").textContent = "\u20B90.00";
    $("eta-box").classList.add("hidden");
    $("recs-box").classList.add("hidden");
    return;
  }

  let total = 0;
  box.innerHTML = "";
  for (const it of items) {
    total += it.unit_price * it.qty;
    const row = document.createElement("div");
    row.className = "cart-row";
    row.innerHTML = `
      <span>${it.product_name} <small class="muted">(\u20B9${it.unit_price})</small></span>
      <div class="qty-ctrl">
        <button class="dec">-</button>
        <strong>${it.qty}</strong>
        <button class="inc">+</button>
      </div>
    `;
    row.querySelector(".dec").onclick = () => {
      it.qty -= 1;
      if (it.qty <= 0) state.cart.delete(it.sku);
      renderCart();
    };
    row.querySelector(".inc").onclick = () => {
      it.qty += 1;
      renderCart();
    };
    box.appendChild(row);
  }
  $("cart-total").textContent = `\u20B9${total.toFixed(2)}`;

  // Fetch stretch-goal Basket Recommendations & live AI ETA in parallel
  const skuCsv = items.map((i) => i.sku).join(",");
  const { lat, lon } = getCustomerCoords();
  const payload = { lat, lon, items: items.map((i) => ({ sku: i.sku, qty: i.qty })) };

  try {
    const [recsRes, etaRes] = await Promise.all([
      api(`/api/recommendations?skus=${skuCsv}`),
      api("/api/eta", { method: "POST", body: JSON.stringify(payload) }),
    ]);

    if (recsRes.recommendations && recsRes.recommendations.length > 0) {
      $("recs-box").classList.remove("hidden");
      const rList = $("recs-list");
      rList.innerHTML = "";
      for (const rec of recsRes.recommendations.slice(0, 4)) {
        const chip = document.createElement("button");
        chip.className = "rec-chip";
        chip.textContent = `+ ${rec.product_name} (\u20B9${rec.unit_price}  /  ${rec.lift}x lift)`;
        chip.onclick = () => addToCart(rec);
        rList.appendChild(chip);
      }
    } else {
      $("recs-box").classList.add("hidden");
    }

    $("eta-box").classList.remove("hidden");
    $("eta-mins").textContent = `${etaRes.eta_minutes} min`;
    $("eta-store").textContent = etaRes.assigned_store.store_id;
    $("eta-rider").textContent = etaRes.assigned_rider.rider_id;
    $("eta-rdist").textContent = etaRes.rider_distance_km;
    $("eta-aims").textContent = etaRes.ai_latency_ms;
    const rr = $("reroute-banner");
    if (etaRes.rerouted) {
      rr.classList.remove("hidden");
      rr.textContent = `AUTO-REROUTED: ${etaRes.reroute_reason}`;
    } else {
      rr.classList.add("hidden");
    }
  } catch (err) {
    $("eta-box").classList.remove("hidden");
    $("eta-mins").textContent = "Unavailable";
    $("reroute-banner").classList.remove("hidden");
    $("reroute-banner").textContent = err.message;
  }
}

async function placeOrder() {
  const items = Array.from(state.cart.values());
  if (!items.length) return;
  const { lat, lon } = getCustomerCoords();
  $("btn-place-order").disabled = true;
  try {
    const ord = await api("/api/orders", {
      method: "POST",
      body: JSON.stringify({
        customer_id: "CUST-LIVE-01",
        customer_name: "Utkarsh Tiwari",
        lat,
        lon,
        items: items.map((i) => ({ sku: i.sku, qty: i.qty })),
      }),
    });
    state.activeOrder = ord;
    state.cart.clear();
    renderCart();
    renderOrderTracker();
    loadCatalogue();
    drawNaviMap();
  } catch (err) {
    alert(`Order failed: ${err.message}`);
    $("btn-place-order").disabled = false;
  }
}

function renderOrderTracker() {
  const box = $("live-order-tracker");
  const o = state.activeOrder;
  if (!o) return;
  const rerouteNote = o.rerouted
    ? `<div class="reroute-banner">REROUTED: ${o.reroute_reason}</div>`
    : "";
  box.innerHTML = `
    <div><strong>${o.order_id}</strong>  /  Status: <span class="badge live-pill">${o.status.toUpperCase()}</span></div>
    <div class="sub mt">Dark Store: <strong>${o.store_id}</strong>  /  Rider: <strong>${o.rider_id}</strong>  /  AI ETA: <strong>${(o.eta_seconds / 60).toFixed(1)} min</strong>  /  H3: <code>${o.h3_index}</code></div>
    ${rerouteNote}
  `;
}

async function drawNaviMap() {
  const mapEl = $("navi-map");
  if (!mapEl) return;
  if (!window.L) {
    mapEl.innerHTML = '<div class="map-fallback">Map library unavailable. H3 zone and routing APIs remain available.</div>';
    return;
  }
  const { lat, lon } = getCustomerCoords();
  const locationKey = `${lat.toFixed(5)},${lon.toFixed(5)}`;
  try {
    if (!state.mapGeo || state.mapCustomerKey !== locationKey) {
      state.mapGeo = await api(`/api/geo/map?lat=${encodeURIComponent(lat)}&lon=${encodeURIComponent(lon)}`);
      state.mapCustomerKey = locationKey;
      $("customer-zone").textContent = state.mapGeo.customer.h3_index;
      $("zone-resolution").textContent = `resolution ${state.mapGeo.resolution}`;
    }
  } catch (err) {
    $("customer-zone").textContent = "unavailable";
    $("address-status").textContent = `H3 map data unavailable: ${err.message}`;
    return;
  }

  if (!state.map) {
    state.map = L.map(mapEl, { zoomControl: true, scrollWheelZoom: false }).setView([lat, lon], 11);
    L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
      maxZoom: 19,
      attribution: '&copy; <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noreferrer">OpenStreetMap contributors</a>',
    }).addTo(state.map);
    state.mapLayers = L.layerGroup().addTo(state.map);
    state.mapViewKey = null;
  }
  if (state.mapViewKey !== locationKey) {
    const cityBounds = L.latLngBounds(state.mapGeo.stores.map((store) => [store.lat, store.lon]));
    cityBounds.extend([lat, lon]);
    state.map.fitBounds(cityBounds, { padding: [18, 18], maxZoom: 12, animate: true });
    state.mapViewKey = locationKey;
  }
  state.mapLayers.clearLayers();

  for (const cell of state.mapGeo.cells) {
    const selected = cell.h3_index === state.mapGeo.customer.h3_index;
    L.polygon(cell.boundary, {
      color: selected ? "#d94f88" : "#5b54e8",
      weight: selected ? 2.5 : 1.5,
      opacity: selected ? 1 : 0.82,
      fillColor: selected ? "#ec78a7" : "#837df2",
      fillOpacity: selected ? 0.23 : 0.14,
    }).bindPopup(`<strong>H3 ${cell.h3_index}</strong><br>Stores: ${cell.store_ids.join(", ")}<br>Cell center: ${cell.center[0].toFixed(5)}, ${cell.center[1].toFixed(5)}<br>Resolution ${state.mapGeo.resolution}`).addTo(state.mapLayers);
  }
  if (!state.mapGeo.cells.some((cell) => cell.h3_index === state.mapGeo.customer.h3_index)) {
    const customerCell = state.mapGeo.customer;
    L.polygon(customerCell.boundary, {
      color: "#d94f88", weight: 2.5, opacity: 1,
      fillColor: "#ec78a7", fillOpacity: 0.23,
    }).bindPopup(`<strong>Delivery H3 ${customerCell.h3_index}</strong><br>Cell center: ${customerCell.center[0].toFixed(5)}, ${customerCell.center[1].toFixed(5)}<br>Resolution ${state.mapGeo.resolution}`).addTo(state.mapLayers);
  }
  for (const store of state.mapGeo.stores) {
    const live = state.stores.find((item) => item.store_id === store.store_id) || {};
    const drained = (live.stockout_skus || 0) >= 5;
    L.circleMarker([store.lat, store.lon], {
      radius: 7, color: "#fff", weight: 2, fillColor: drained ? "#d84b56" : "#514bd5", fillOpacity: 1,
    }).bindPopup(`<strong>${store.store_id}</strong><br>${store.store_name}<br>H3 ${store.h3_index}`).addTo(state.mapLayers);
  }
  for (const rider of state.riders) {
    if (Number.isFinite(Number(rider.lat)) && Number.isFinite(Number(rider.lon))) {
      L.circleMarker([Number(rider.lat), Number(rider.lon)], {
        radius: 4, color: "#fff", weight: 1, fillColor: rider.status === "available" ? "#169b72" : "#dc8b18", fillOpacity: 0.95,
      }).bindPopup(`<strong>${rider.rider_id}</strong><br>${rider.status || "rider"}`).addTo(state.mapLayers);
    }
  }
  L.circleMarker([lat, lon], { radius: 8, color: "#fff", weight: 2, fillColor: "#e5538d", fillOpacity: 1 })
    .bindPopup(`<strong>Delivery point</strong><br>H3 ${state.mapGeo.customer.h3_index}<br>Cell center: ${state.mapGeo.customer.center[0].toFixed(5)}, ${state.mapGeo.customer.center[1].toFixed(5)}`).addTo(state.mapLayers);

  if (state.activeOrder) {
    const store = state.mapGeo.stores.find((item) => item.store_id === state.activeOrder.store_id);
    if (store) L.polyline([[store.lat, store.lon], [lat, lon]], { color: "#e5538d", weight: 3, dashArray: "7 7", opacity: 0.8 }).addTo(state.mapLayers);
  }
  if (!state.mapSizeTimer) state.mapSizeTimer = setTimeout(() => state.map.invalidateSize(), 120);
  else { clearTimeout(state.mapSizeTimer); state.mapSizeTimer = setTimeout(() => state.map.invalidateSize(), 120); }
}

async function searchAddress() {
  const query = $("address-query").value.trim();
  const resultsBox = $("address-results");
  const status = $("address-status");
  if (query.length < 3) {
    status.textContent = "Enter at least 3 characters to search.";
    resultsBox.classList.add("hidden");
    return;
  }
  const button = $("btn-address-search");
  button.disabled = true;
  status.textContent = "Searching OpenStreetMap for Navi Mumbai addresses…";
  resultsBox.classList.add("hidden");
  try {
    const data = await api(`/api/geocode?q=${encodeURIComponent(query)}`);
    resultsBox.replaceChildren();
    if (!data.results.length) {
      status.textContent = "No match found in the Navi Mumbai delivery area. Try a sector, landmark, or locality.";
      return;
    }
    status.textContent = `Found ${data.results.length} location${data.results.length === 1 ? "" : "s"} via ${data.provider}. Choose one to set your delivery point.`;
    for (const result of data.results) {
      const option = document.createElement("button");
      option.type = "button";
      option.className = "address-result";
      option.textContent = result.label;
      option.onclick = async () => {
        state.customerLocation = { lat: result.lat, lon: result.lon, label: result.label };
        const select = $("zone-select");
        let custom = select.querySelector("option[data-custom-zone]");
        if (!custom) {
          custom = document.createElement("option");
          custom.dataset.customZone = "true";
          select.insertBefore(custom, select.firstChild);
        }
        custom.value = `${result.lat},${result.lon}`;
        custom.textContent = "Searched address";
        select.value = custom.value;
        status.textContent = `Delivery point selected: ${result.label}`;
        resultsBox.classList.add("hidden");
        state.mapGeo = null;
        await Promise.all([loadCatalogue(), renderCart(), drawNaviMap()]);
      };
      resultsBox.appendChild(option);
    }
    resultsBox.classList.remove("hidden");
  } catch (err) {
    status.textContent = `${err.message}. You can still choose one of the demo zones.`;
  } finally {
    button.disabled = false;
  }
}
async function loadOpsOverview() {
  const data = await api("/api/ops/overview");
  state.stores = data.stores;
  state.riders = data.riders;
  drawNaviMap();

  const hm = $("store-heatmap");
  hm.innerHTML = "";
  for (const s of data.stores) {
    const cls = s.stockout_skus >= 5 ? "crit" : s.low_stock_skus >= 5 ? "warn" : "";
    const tile = document.createElement("div");
    tile.className = `store-tile ${cls}`;
    tile.innerHTML = `
      <div class="st-head"><span>${s.store_id}</span><span>${s.health_pct}%</span></div>
      <div>Stockouts: <strong>${s.stockout_skus}</strong>  /  Low: <strong>${s.low_stock_skus}</strong></div>
      <div>Rain SKUs avg: <strong>${s.rain_basket_avg_qty}</strong></div>
      <div class="muted">5m Funnel: ${s.funnel_5m.placed}p / ${s.funnel_5m.delivered}d (\u20B9${Math.round(s.funnel_5m.revenue)})</div>
    `;
    hm.appendChild(tile);
  }

  const slaTbody = $("sla-tbody");
  slaTbody.innerHTML = "";
  for (const t of data.sla_timers) {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${t.order_id} ${t.rerouted ? "REROUTED" : ""}</td>
      <td>${t.store_id}</td>
      <td>${t.status}</td>
      <td>${t.elapsed_sec}s</td>
      <td style="color:${t.breached ? "#f87171" : "#4ade80"};font-weight:700">${t.breached ? "BREACHED" : `${t.remaining_sec}s`}</td>
    `;
    slaTbody.appendChild(tr);
  }

  renderAlerts(data.alerts);
  renderRestockTable(data.restock);
}

function renderAlerts(alerts) {
  const feed = $("alerts-feed");
  $("alerts-count").textContent = `${alerts.length} alerts`;
  feed.innerHTML = "";
  for (const a of alerts) {
    const div = document.createElement("div");
    div.className = `alert-item ${a.severity === "critical" ? "critical" : ""}`;
    div.innerHTML = `<strong>[${a.type.toUpperCase()}]</strong> ${a.message}`;
    feed.appendChild(div);
  }
}

function prependAlert(alert) {
  const feed = $("alerts-feed");
  if (!feed) return;
  const div = document.createElement("div");
  div.className = `alert-item ${alert.severity === "critical" ? "critical" : ""}`;
  div.innerHTML = `<strong>[${alert.type.toUpperCase()}]</strong> ${alert.message}`;
  feed.prepend(div);
  while (feed.children.length > 40) feed.lastChild.remove();
}

function renderRestockTable(restock) {
  const tbody = $("restock-tbody");
  if (!tbody || !restock || !restock.items) return;
  tbody.innerHTML = "";
  for (const it of restock.items.slice(0, 35)) {
    const tr = document.createElement("tr");
    const uColor = it.urgency === "CRITICAL" ? "#f87171" : it.urgency === "HIGH" ? "#fbbf24" : "#38bdf8";
    tr.innerHTML = `
      <td>${it.store_id}</td>
      <td>${it.product_name} ${it.is_rain_surge ? "RAIN SURGE" : ""}</td>
      <td>${it.current_stock}</td>
      <td>${it.predicted_4h_demand}</td>
      <td><strong>+${it.suggested_restock_qty}</strong></td>
      <td style="color:${uColor};font-weight:700">${it.urgency}</td>
      <td><button class="btn btn-secondary btn-sm">Restock</button></td>
    `;
    tr.querySelector("button").onclick = async () => {
      await api("/api/demo/restock", {
        method: "POST",
        body: JSON.stringify({ store_id: it.store_id, sku: it.sku, qty: Math.max(20, it.suggested_restock_qty) }),
      });
      setTimeout(loadOpsOverview, 400);
    };
    tbody.appendChild(tr);
  }
}

async function loadGoldAnalytics() {
  const data = await api("/api/analytics/gold");
  if (!data.ready) return;
  const k = data.kpis;
  $("gold-kpis").innerHTML = `
    <div class="kpi-card"><div class="sub">Historical Orders (60d)</div><div class="k-val">${k.total_historical_orders.toLocaleString()}</div></div>
    <div class="kpi-card"><div class="sub">Total Gold Revenue</div><div class="k-val">\u20B9${k.total_revenue.toLocaleString()}</div></div>
    <div class="kpi-card"><div class="sub">Avg SLA Adherence (&le;10m)</div><div class="k-val">${k.avg_sla_adherence_pct}%</div></div>
    <div class="kpi-card"><div class="sub">Avg Stock-Out Risk</div><div class="k-val">${k.avg_stockout_risk_pct}%</div></div>
  `;

  $("dq-json").textContent = JSON.stringify(data.data_quality, null, 2);

  const chart = $("hourly-chart");
  chart.innerHTML = "";
  const maxOrd = Math.max(1, ...data.by_hour.map((h) => h.total_orders));
  for (const h of data.by_hour) {
    const col = document.createElement("div");
    col.className = "bar-col";
    const pct = Math.round((h.total_orders / maxOrd) * 180);
    col.innerHTML = `<div class="bar" style="height:${pct}px" title="${h.hour}:00 - ${h.total_orders} orders"></div><span>${h.hour}h</span>`;
    chart.appendChild(col);
  }

  const tbody = $("gold-store-tbody");
  tbody.innerHTML = "";
  for (const s of data.by_store) {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td><strong>${s.store_id}</strong></td>
      <td>${s.total_orders}</td>
      <td>${s.delivered_orders}</td>
      <td>${s.cancelled_orders}</td>
      <td>\u20B9${Number(s.revenue).toLocaleString()}</td>
      <td>${s.sla_adherence_pct}%</td>
      <td>${s.avg_delivery_sec}s</td>
      <td>${s.stockout_risk_pct}%</td>
    `;
    tbody.appendChild(tr);
  }
}

function renderSaarthiPreview(t) {
  if (!$("saarthi-payload-json")) return;
  const partitions = Number((t.kafka_topic_partitions || {}).order_events || 0);
  const metrics = {
    sim_eps: Math.round(t.simulator_eps || 0),
    kafka_eps: Math.round(t.kafka_eps || 0),
    partitions,
    stream_eps: Math.round(t.stream_worker_eps || 0),
    lag: Number(t.consumer_lag || 0),
    hot_writes_ps: Math.round(t.hot_store_writes_ps || 0),
    ai_scored_ps: Number(t.ai_scored_ps || 0),
    ai_p95_ms: Number(t.ai_p95_ms || 0),
    e2e_p95_ms: Number(t.e2e_p95_ms || 0),
    ws_clients: Number(t.ws_clients || 0),
    gold_rows: Number(t.gold_rows || 0),
    dq_checks: Number(t.dq_checks || 0),
    produced_total: Number(t.produced_total || 0),
    processed_total: Number(t.consumed_total || 0),
  };
  const kafkaRateReady = t.kafka_eps_status === "ready";
  const display = {
    "sb-eps": `${metrics.sim_eps.toLocaleString()} / ${kafkaRateReady ? metrics.kafka_eps.toLocaleString() : "--"}`,
    "sb-stream": metrics.stream_eps.toLocaleString(),
    "sb-partitions": metrics.partitions.toLocaleString(), "sb-lag": metrics.lag.toLocaleString(),
    "sb-writes": metrics.hot_writes_ps.toLocaleString(), "sb-ai-rate": metrics.ai_scored_ps.toLocaleString(),
    "sb-ai-p95": `${metrics.ai_p95_ms} ms`, "sb-e2e": `${metrics.e2e_p95_ms} ms`,
    "sb-clients": metrics.ws_clients.toLocaleString(), "sb-gold": metrics.gold_rows.toLocaleString(),
    "sb-dq": metrics.dq_checks.toLocaleString(),
    "sb-totals": `${metrics.produced_total.toLocaleString()} / ${metrics.processed_total.toLocaleString()}`,
  };
  for (const [id, value] of Object.entries(display)) $(id).textContent = value;
  $("saarthi-payload-json").textContent = JSON.stringify({ action: "hack_beacon", hack: 1, team: 3, m: metrics }, null, 2);
}

async function refreshSaarthiStatus() {
  try {
    const status = await api("/api/saarthi/beacon");
    $("saarthi-connection").textContent = status.active ? "Sending every 10 seconds" : "Not connected";
    $("saarthi-connection").classList.toggle("connected", status.active);
    $("saarthi-start").disabled = status.active;
    $("saarthi-stop").disabled = !status.active;
    if (status.last_sent_at) $("saarthi-last-sent").textContent = `Last attempt: ${status.last_sent_at}`;
    if (status.last_result) $("saarthi-message").textContent = status.last_result;
  } catch (_) {}
}

function setupSaarthiBeacon() {
  $("saarthi-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const btn = $("saarthi-start");
    btn.disabled = true; btn.textContent = "Connecting...";
    $("saarthi-message").textContent = "Connecting to Saarthi...";
    try {
      const result = await api("/api/saarthi/beacon/start", { method: "POST", body: JSON.stringify({ key: $("saarthi-beacon-key").value }) });
      $("saarthi-beacon-key").value = "";
      $("saarthi-message").textContent = result.message;
      await refreshSaarthiStatus();
    } catch (error) {
      $("saarthi-message").textContent = `Could not connect: ${error.message}`;
      btn.disabled = false;
    } finally { btn.textContent = "Connect and send"; }
  });
  $("saarthi-stop").addEventListener("click", async () => {
    try {
      const result = await api("/api/saarthi/beacon/stop", { method: "POST" });
      $("saarthi-message").textContent = result.message;
      await refreshSaarthiStatus();
    } catch (error) { $("saarthi-message").textContent = `Could not stop: ${error.message}`; }
  });
  refreshSaarthiStatus();
}

function setupEvents() {
  document.querySelectorAll(".tab").forEach((btn) => {
    btn.onclick = () => {
      document.querySelectorAll(".tab").forEach((b) => b.classList.remove("active"));
      document.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
      btn.classList.add("active");
      $(`tab-${btn.dataset.tab}`).classList.add("active");
      if (btn.dataset.tab === "ops") loadOpsOverview();
      if (btn.dataset.tab === "analytics") loadGoldAnalytics();
      if (btn.dataset.tab === "customer") setTimeout(() => state.map && state.map.invalidateSize(), 120);
      if (btn.dataset.tab === "saarthi") refreshSaarthiStatus();
    };
  });

  $("search-input").oninput = () => loadCatalogue();
  $("dept-select").onchange = () => loadCatalogue();
  $("zone-select").onchange = () => {
    state.customerLocation = null;
    const custom = $("zone-select").querySelector("option[data-custom-zone]");
    if (custom) custom.remove();
    $("address-status").textContent = "";
    state.mapGeo = null;
    loadCatalogue();
    renderCart();
    drawNaviMap();
  };
  $("btn-address-search").onclick = searchAddress;
  $("address-query").addEventListener("keydown", (event) => { if (event.key === "Enter") searchAddress(); });
  $("btn-place-order").onclick = placeOrder;

  $("btn-quick-rain-cart").onclick = async () => {
    const { lat, lon } = getCustomerCoords();
    const res = await api(`/api/catalogue?q=cookie&lat=${lat}&lon=${lon}&limit=3`);
    const res2 = await api(`/api/catalogue?q=tea&lat=${lat}&lon=${lon}&limit=3`);
    for (const p of [...res.items.slice(0, 1), ...res2.items.slice(0, 1)]) {
      addToCart(p);
    }
  };

  $("btn-rain").onclick = async () => {
    await api("/api/demo/rain", {
      method: "POST",
      body: JSON.stringify({ enabled: !state.rainMode, drain_target_stores: true }),
    });
    setTimeout(() => {
      loadCatalogue();
      loadOpsOverview();
    }, 600);
  };

  $("btn-burst").onclick = async () => {
    state.burstMode = !state.burstMode;
    $("btn-burst").textContent = state.burstMode ? "Stop burst" : "5k/s burst";
    await api("/api/demo/simulator", {
      method: "POST",
      body: JSON.stringify({ rate_eps: state.burstMode ? 5000 : 40 }),
    });
  };

  $("btn-sla-test").onclick = async () => {
    const r = await api("/api/demo/sla_breach_test", { method: "POST" });
    alert(`Injected delayed order ${r.injected_order_id} (${r.age_seconds}s old). Watch Live Alerts!`);
    setTimeout(loadOpsOverview, 1200);
  };

  $("btn-restock-all").onclick = async () => {
    await api("/api/demo/restock", {
      method: "POST",
      body: JSON.stringify({ restock_critical: true }),
    });
    setTimeout(loadOpsOverview, 700);
  };
}

async function init() {
  setupEvents();
  setupSaarthiBeacon();
  connectWebSocket();
  await Promise.all([loadCatalogue(), loadOpsOverview()]);
}

init();








