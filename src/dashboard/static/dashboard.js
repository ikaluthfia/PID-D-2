const ALERT_KEYS = {
  HARSH_BRAKING: "count-harsh-braking",
  HARSH_ACCEL: "count-harsh-accel",
  OVERSPEED: "count-overspeed",
  FUEL_DROP: "count-fuel-drop",
};

const numberFormat = new Intl.NumberFormat("id-ID", {
  maximumFractionDigits: 2,
});

let map;
let markerLayer;
let refreshing = false;

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, (character) => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#39;",
  })[character]);
}

function formatNumber(value) {
  return value === null || value === undefined ? "—" : numberFormat.format(value);
}

function formatTimestamp(value) {
  return value ? escapeHtml(value.replace("T", " ").replace("Z", " UTC")) : "—";
}

async function fetchJson(path) {
  const response = await fetch(path, { cache: "no-store" });
  if (!response.ok) {
    throw new Error(`${path}: HTTP ${response.status}`);
  }
  return response.json();
}

function setupMap() {
  if (!window.L || map) {
    return;
  }
  map = L.map("map").setView([-6.9, 107.6], 7);
  L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
    maxZoom: 19,
    attribution: "&copy; OpenStreetMap",
  }).addTo(map);
  markerLayer = L.layerGroup().addTo(map);
}

function renderPositions(payload) {
  setupMap();
  if (!map || !markerLayer) {
    return;
  }
  markerLayer.clearLayers();
  const bounds = [];
  const colors = { moving: "#24966f", stopped: "#87939b", alert: "#d8443e" };
  for (const position of payload.positions || []) {
    if (position.lat === null || position.lon === null) {
      continue;
    }
    const point = [position.lat, position.lon];
    bounds.push(point);
    const popup = [
      `<strong>${escapeHtml(position.device_id)}</strong>`,
      `Plat: ${escapeHtml(position.vehicle_id || "—")}`,
      `Kecepatan: ${formatNumber(position.speed_kmh)} km/jam`,
      `BBM: ${formatNumber(position.fuel_pct)}%`,
    ].join("<br>");
    L.circleMarker(point, {
      radius: 8,
      color: "#ffffff",
      weight: 2,
      fillColor: colors[position.status] || colors.stopped,
      fillOpacity: 0.95,
    }).bindPopup(popup).addTo(markerLayer);
  }
  if (bounds.length) {
    map.fitBounds(bounds, { padding: [24, 24], maxZoom: 10 });
  }
}

function renderKpi(payload) {
  document.getElementById("active-trucks").textContent = payload.active_trucks ?? 0;
  document.getElementById("avg-speed").textContent = formatNumber(payload.avg_speed_kmh);
  for (const [type, elementId] of Object.entries(ALERT_KEYS)) {
    document.getElementById(elementId).textContent =
      payload.alerts_last_hour?.[type] ?? 0;
  }
}

function renderAlerts(payload) {
  const rows = payload.alerts || [];
  document.getElementById("alerts-table").innerHTML = rows.length
    ? rows.map((alert) => {
      const severity = alert.alert_type === "FUEL_DROP" ? "critical" : alert.severity;
      const className = severity === "critical" ? "severity critical" : "severity";
      return `<tr>
        <td>${formatTimestamp(alert.timestamp)}</td>
        <td>${escapeHtml(alert.vehicle_id || alert.device_id)}</td>
        <td>${escapeHtml(alert.alert_type)}</td>
        <td><span class="${className}">${escapeHtml(severity)}</span></td>
      </tr>`;
    }).join("")
    : '<tr><td class="empty-row" colspan="4">Belum ada alert</td></tr>';
}

function renderScores(payload) {
  document.getElementById("scores-date").textContent =
    `Tanggal terbaru: ${escapeHtml(payload.date || "—")} (UTC)`;
  for (const [key, elementId] of [["lowest", "scores-low"], ["highest", "scores-high"]]) {
    const rows = payload[key] || [];
    document.getElementById(elementId).innerHTML = rows.length
      ? rows.map((row) => `<tr>
          <td>${escapeHtml(row.driver_id)} · ${escapeHtml(row.name)}</td>
          <td>${formatNumber(row.driver_score)}</td>
        </tr>`).join("")
      : '<tr><td class="empty-row" colspan="2">Belum ada skor</td></tr>';
  }
}

function renderDq(payload) {
  const rows = payload.rows || [];
  document.getElementById("dq-table").innerHTML = rows.length
    ? rows.map((row) => `<tr>
        <td>${escapeHtml(row.jenis)}</td>
        <td>${formatNumber(row.disisipkan)}</td>
        <td>${formatNumber(row.tertangkap)}</td>
        <td>${formatNumber(row.benar)}</td>
        <td>${formatNumber(row.persen_tertangkap)}%</td>
      </tr>`).join("")
    : '<tr><td class="empty-row" colspan="5">Belum ada laporan DQ</td></tr>';
}

async function refreshDashboard() {
  if (refreshing) {
    return;
  }
  refreshing = true;
  const status = document.getElementById("refresh-status");
  const endpoints = [
    ["/api/positions", renderPositions],
    ["/api/kpi", renderKpi],
    ["/api/alerts", renderAlerts],
    ["/api/scores", renderScores],
    ["/api/dq", renderDq],
  ];
  try {
    const results = await Promise.allSettled(
      endpoints.map(([path]) => fetchJson(path)),
    );
    const errors = [];
    results.forEach((result, index) => {
      if (result.status === "fulfilled") {
        endpoints[index][1](result.value);
      } else {
        errors.push(result.reason.message);
      }
    });
    const dataTime = results.find(
      (result) => result.status === "fulfilled" && result.value.latest_data_timestamp,
    );
    if (errors.length) {
      status.textContent = `Gagal memperbarui sebagian data: ${errors.join("; ")}`;
    } else {
      status.textContent = dataTime
        ? `Data terbaru: ${formatTimestamp(dataTime.value.latest_data_timestamp)}`
        : "Belum ada data telematika";
    }
  } finally {
    refreshing = false;
  }
}

refreshDashboard();
window.setInterval(refreshDashboard, 5000);
