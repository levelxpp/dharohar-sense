// Dharohar Sense dashboard. Plain JS, no build step.
const $ = (s) => document.querySelector(s);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const api = (p) => fetch(p).then((r) => { if (!r.ok) throw new Error(p + " " + r.status); return r.json(); });
const fmtTime = (t) => (t ? new Date(t).toLocaleTimeString() : "–");
const COLORS = { NORMAL: "#16a34a", WATCH: "#ca8a04", WARNING: "#ea580c", DANGER: "#dc2626" };

// ---------- tabs ----------
document.querySelectorAll("nav button").forEach((b) =>
  b.addEventListener("click", () => {
    document.querySelectorAll("nav button, .tab").forEach((x) => x.classList.remove("active"));
    b.classList.add("active");
    $("#" + b.dataset.tab).classList.add("active");
    if (b.dataset.tab === "officer") map.invalidateSize();
    if (b.dataset.tab === "csr") loadEnergy();
    if (b.dataset.tab === "pipeline") loadPipeline();
  })
);

// ---------- map ----------
const map = L.map("map").setView([27.05, 94.0], 8);
L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
  maxZoom: 15, attribution: "&copy; OpenStreetMap contributors",
}).addTo(map);
L.control.scale({ imperial: false }).addTo(map);
const villageMarkers = {};
const villageLabels = {};
let houseLayer = L.layerGroup().addTo(map);

function kpi(label, value) { return `<div class="kpi"><div class="v">${esc(value)}</div><div class="l">${esc(label)}</div></div>`; }

async function loadOverview() {
  const o = await api("/api/overview");
  const t = o.totals;
  $("#kpis").innerHTML =
    kpi("homes monitored", t.houses ?? 0) + kpi("in DANGER", t.DANGER ?? 0) + kpi("in WARNING", t.WARNING ?? 0) +
    kpi("on WATCH", t.WATCH ?? 0) + kpi("villages in danger", t.villages_in_danger ?? 0) + kpi("sensors offline", t.offline ?? 0);
  for (const v of o.villages) {
    const state = v.state === "DANGER" ? "DANGER" : v.worst;
    const r = 6 + Math.sqrt(v.houses) * 0.8;
    const html = `<b>${esc(v.name)}</b> (${esc(v.id)}, ${esc(v.district)})<br>${v.houses} homes · ` +
      `${v.counts.DANGER} danger · ${v.counts.WARNING} warning · ${v.counts.WATCH} watch · ${v.offline} offline` +
      (v.state === "DANGER" ? `<br><b style="color:#dc2626">Village DANGER</b>` : "");
    let m = villageMarkers[v.id];
    if (!m) {
      m = L.circleMarker([v.lat, v.lng], { radius: r, weight: 2 }).addTo(map);
      m.on("click", () => openVillage(v.id, v.name));
      villageMarkers[v.id] = m;
    }
    m.setStyle({ color: COLORS[state], fillColor: COLORS[state], fillOpacity: state === "NORMAL" ? 0.35 : 0.7 });
    // Name the villages that need attention; the rest are named on hover.
    if (state !== "NORMAL" && !villageLabels[v.id]) {
      villageLabels[v.id] = L.tooltip({ permanent: true, direction: "right", offset: [r, 0], className: "vlabel" })
        .setContent(esc(v.name)).setLatLng([v.lat, v.lng]).addTo(map);
    } else if (state === "NORMAL" && villageLabels[v.id]) {
      villageLabels[v.id].remove();
      delete villageLabels[v.id];
    }
    m.bindTooltip(html);
  }
}

// ---------- alert feed ----------
const feedScopes = () => new Set([...document.querySelectorAll(".filters input:checked")].map((i) => i.value));
document.querySelectorAll(".filters input").forEach((i) => i.addEventListener("change", loadFeed));

function alertItem(a, isNew) {
  const sms = (a.sms || []).map((s) => esc(s.split(":")[0])).join(", ");
  const who = a.scope === "village" ? `Village ${esc(a.village)}` : esc(a.house_id);
  return `<li class="${isNew ? "new" : ""}" data-house="${esc(a.house_id || "")}" data-village="${esc(a.village)}">
    <span class="pill ${esc(a.to_state)}">${esc(a.to_state)}</span> <b>${who}</b>
    <span class="muted small">${fmtTime(a.created_at)}</span><br>
    <span class="small">${esc(a.reason)}</span> ${sms ? `<span class="sms">· SMS ${sms}</span>` : ""}</li>`;
}

async function loadFeed() {
  const list = await api("/api/alerts?limit=150");
  const scopes = feedScopes();
  $("#feed").innerHTML = list.filter((a) => scopes.has(a.scope)).map((a) => alertItem(a, false)).join("");
}
$("#feed").addEventListener("click", (e) => {
  const li = e.target.closest("li");
  if (!li) return;
  if (li.dataset.house) openHouse(li.dataset.house);
  else openVillage(li.dataset.village, li.dataset.village);
});

let refreshTimer = null;
function connectStream() {
  const es = new EventSource("/api/stream");
  es.onopen = () => $("#live").classList.remove("off");
  es.onerror = () => $("#live").classList.add("off");
  es.addEventListener("alerts", (ev) => {
    const scopes = feedScopes();
    const items = JSON.parse(ev.data).filter((a) => scopes.has(a.scope));
    $("#feed").insertAdjacentHTML("afterbegin", items.map((a) => alertItem(a, true)).join(""));
    while ($("#feed").children.length > 300) $("#feed").lastElementChild.remove();
    clearTimeout(refreshTimer);
    refreshTimer = setTimeout(loadOverview, 800); // coalesce bursts
  });
}

// ---------- village + house ----------
async function openVillage(id, name) {
  const houses = await api(`/api/villages/${encodeURIComponent(id)}/houses`);
  $("#village-panel").hidden = false;
  $("#village-title").textContent = `${name} (${id}) · ${houses.length} homes`;
  const order = { DANGER: 0, WARNING: 1, WATCH: 2, NORMAL: 3 };
  houses.sort((a, b) => order[a.state] - order[b.state] || (b.water_cm ?? 0) - (a.water_cm ?? 0));
  $("#village-houses").innerHTML = houses.slice(0, 200).map((h) =>
    `<tr data-id="${esc(h.id)}"><td>${esc(h.id)}</td><td>${esc(h.design)}</td><td><span class="pill ${esc(h.state)}">${esc(h.state)}</span></td>
     <td>${h.water_cm == null ? "–" : h.water_cm.toFixed(1)}</td><td>${fmtTime(h.ts)}</td></tr>`).join("");
  houseLayer.clearLayers();
  for (const h of houses) {
    L.circleMarker([h.lat, h.lng], { radius: 3, color: COLORS[h.state], weight: 1, fillOpacity: 0.9 })
      .bindTooltip(`${h.id} · ${h.state} · ${h.water_cm ?? "–"} cm`).on("click", () => openHouse(h.id)).addTo(houseLayer);
  }
  const ll = houses.map((h) => [h.lat, h.lng]);
  if (ll.length) map.fitBounds(ll, { padding: [30, 30], maxZoom: 14 });
}
$("#village-houses").addEventListener("click", (e) => {
  const tr = e.target.closest("tr");
  if (tr) openHouse(tr.dataset.id);
});

async function openHouse(id) {
  const d = await api(`/api/houses/${encodeURIComponent(id)}?hours=6`);
  const h = d.house;
  $("#house-panel").hidden = false;
  $("#house-title").textContent = `${h.ID} · ${h.Design}${h.Control ? " (control home)" : ""}`;
  $("#house-sub").textContent = `${h.VillageName}, ${h.District} · raised floor ${h.Plinth.toFixed(0)} cm`;
  drawChart($("#chart-water"), d.series, [{ key: "water", color: "#1d4ed8" }], [30, 60, 90]);
  drawChart($("#chart-temp"), d.series, [{ key: "indoor", color: "#0f766e" }, { key: "outdoor", color: "#ea580c" }], []);
  $("#house-alerts").innerHTML = d.alerts.length ? d.alerts.map((a) =>
    `<li><span class="pill ${esc(a.to_state)}">${esc(a.to_state)}</span> ${fmtTime(a.created_at)} · ${esc(a.reason)}</li>`).join("") : "<li class='muted'>none</li>";
  $("#verify").innerHTML = d.verify.ok ? `<span class="badge ok">chain verified</span>` : `<span class="badge bad">tampered at #${d.verify.broken_at}</span>`;
  $("#passport").innerHTML = d.passport.map((e) =>
    `<li><b>${esc(e.kind)}</b> ${new Date(e.created_at).toLocaleDateString()} <code>${esc(JSON.stringify(e.body))}</code></li>`).join("");
  if (window.qrcode) {
    const q = qrcode(0, "M");
    q.addData(d.public_url);
    q.make();
    $("#qr").innerHTML = `<a href="${esc(d.public_url)}" target="_blank" title="Open the public Resilience Passport">${q.createSvgTag({ cellSize: 3, margin: 0 })}</a>`;
  }
  $("#house-panel").scrollIntoView({ behavior: "smooth" });
}

// Minimal SVG line chart: series of {t, ...}, optional horizontal guide lines.
function drawChart(svg, series, lines, guides) {
  const W = svg.clientWidth || 500, H = svg.clientHeight || 180, P = { l: 34, r: 8, t: 8, b: 20 };
  svg.setAttribute("viewBox", `0 0 ${W} ${H}`);
  if (!series || !series.length) { svg.innerHTML = `<text x="${W / 2}" y="${H / 2}" text-anchor="middle" fill="#94a3b8">no data yet</text>`; return; }
  const ts = series.map((p) => new Date(p.t).getTime());
  const vals = lines.flatMap((l) => series.map((p) => p[l.key])).concat(guides);
  let lo = Math.min(...vals), hi = Math.max(...vals);
  if (hi - lo < 1) hi = lo + 1;
  const x = (t) => P.l + ((t - ts[0]) / Math.max(1, ts[ts.length - 1] - ts[0])) * (W - P.l - P.r);
  const y = (v) => H - P.b - ((v - lo) / (hi - lo)) * (H - P.t - P.b);
  let out = "";
  for (const g of guides) out += `<line x1="${P.l}" x2="${W - P.r}" y1="${y(g)}" y2="${y(g)}" stroke="#fca5a5" stroke-dasharray="4 4"/><text x="2" y="${y(g) + 4}" font-size="10" fill="#ef4444">${g}</text>`;
  for (const k of [lo, hi]) out += `<text x="2" y="${y(k) + 4}" font-size="10" fill="#64748b">${k.toFixed(0)}</text>`;
  for (const l of lines) {
    const d = series.map((p, i) => `${i ? "L" : "M"}${x(ts[i]).toFixed(1)},${y(p[l.key]).toFixed(1)}`).join("");
    out += `<path d="${d}" fill="none" stroke="${l.color}" stroke-width="1.6"/>`;
  }
  out += `<text x="${P.l}" y="${H - 4}" font-size="10" fill="#64748b">${fmtTime(series[0].t)}</text><text x="${W - P.r}" y="${H - 4}" font-size="10" fill="#64748b" text-anchor="end">${fmtTime(series[series.length - 1].t)}</text>`;
  svg.innerHTML = out;
}

// ---------- CSR ----------
$("#energy-hours").addEventListener("change", loadEnergy);
async function loadEnergy() {
  const e = await api(`/api/energy?hours=${$("#energy-hours").value}`);
  $("#energy-kpis").innerHTML = e.power_saving_pct == null ? kpi("waiting for data", "–") :
    kpi("less electricity than control homes", e.power_saving_pct.toFixed(0) + "%") +
    kpi("cooler indoors", e.indoor_cooler_c.toFixed(1) + " °C") +
    kpi("kWh saved per home per year (at this rate)", e.kwh_saved_per_house_year.toFixed(0));
  $("#energy-rows").innerHTML = (e.groups || []).map((g) =>
    `<tr><td>${esc(g.design)}</td><td>${g.houses}</td><td>${g.avg_power_w.toFixed(0)}</td><td>${g.avg_indoor_c.toFixed(1)}</td><td>${g.avg_outdoor_c.toFixed(1)}</td><td>${g.readings}</td></tr>`).join("");
}

// ---------- pipeline ----------
async function loadPipeline() {
  const p = await api("/api/pipeline");
  const sms = p.sms || {};
  $("#pipe-kpis").innerHTML = kpi("readings in the last minute", p.readings_last_minute) + kpi("homes", p.houses) +
    kpi("rejected readings", p.rejected) + kpi("SMS sent", sms.sent ?? 0) +
    kpi("alert → SMS p50", (p.alert_to_sms_p50_s ?? 0).toFixed(2) + " s") + kpi("alert → SMS p99", (p.alert_to_sms_p99_s ?? 0).toFixed(2) + " s");
  const topics = p.kestrel || {};
  $("#pipe-topics").innerHTML = Object.entries(topics).map(([t, s]) =>
    `<tr><td>${esc(t)}</td><td>${s.high_watermark}</td><td>${Object.entries(s.lag).map(([g, l]) => `${esc(g)}: ${l}`).join(" · ") || "0"}</td></tr>`).join("") ||
    `<tr><td colspan="3">${esc(p.kestrel_error || "no data")}</td></tr>`;
  $("#pipe-sms").innerHTML = Object.entries(sms).map(([k, v]) => `<tr><td>${esc(k)}</td><td>${v}</td></tr>`).join("") || "<tr><td>none yet</td></tr>";
}

loadOverview();
loadFeed();
connectStream();
setInterval(loadOverview, 15000);
setInterval(() => { if ($("#pipeline").classList.contains("active")) loadPipeline(); }, 5000);
