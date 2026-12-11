"use strict";
// Polls the console backend every 5 s (its cache absorbs the rate) and redraws the map and panels.
const POLL_MS = 5000, EXTRAPOLATE_MAX_S = 6;
const COLORS = { OK: "#2e8b57", WATCH: "#d9a400", HIGH: "#c62828" };
const FACILITY_TYPES = { SUBSTATION: "Substation", PUMP_STATION: "Pump station", DEPOT: "Depot", CLINIC: "Clinic",
  SCHOOL: "School", BRIDGE: "Bridge", SHELTER: "Shelter site" };
const CREW_TYPES = { STRUCTURAL: "Structural crew", UTILITY: "Utility crew", MEDICAL: "Medical crew" };

const map = L.map("map").setView([47.45, -122.45], 9);
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
  maxZoom: 18, attribution: "&copy; OpenStreetMap contributors" }).addTo(map);
const layers = { facilities: L.layerGroup().addTo(map), hazards: L.layerGroup().addTo(map),
  crews: L.layerGroup().addTo(map), shelters: L.layerGroup().addTo(map) };

const $ = (id) => document.getElementById(id);
function el(tag, text, cls) { const e = document.createElement(tag); if (text != null) e.textContent = text; if (cls) e.className = cls; return e; }
async function get(path) { const r = await fetch(path); if (!r.ok) throw new Error(path + " " + r.status); return r.json(); }
function fillPanel(node, items, emptyText) {
  node.replaceChildren(...(items.length ? items : [el("div", emptyText, "empty")]));
}
function drillTag(row) { return row.is_drill ? [" ", el("span", "DRILL", "drill-tag")] : []; }

function drawFacilities(rows) {
  layers.facilities.clearLayers();
  for (const f of rows) {
    const m = L.circleMarker([f.lat, f.lon], { radius: f.risk === "HIGH" ? 9 : 6, color: "#fff", weight: 1,
      fillColor: COLORS[f.risk] || "#777", fillOpacity: 0.9 });
    m.bindTooltip(`${f.name} (${FACILITY_TYPES[f.type] || f.type}) risk: ${f.risk}${f.is_drill ? " [DRILL]" : ""}`);
    m.addTo(layers.facilities);
  }
}

function drawHazards(rows) {
  layers.hazards.clearLayers();
  for (const h of rows) {
    if (h.lat == null || h.lon == null) continue;
    // Same exposure rule as the data model: radius_km = 10 ^ (0.5 * magnitude - 1.55).
    const km = h.kind === "QUAKE" && h.magnitude != null ? Math.pow(10, 0.5 * h.magnitude - 1.55) : 5;
    const simulated = h.source === "SIMULATED" || h.is_drill;
    const circle = L.circle([h.lat, h.lon], { radius: km * 1000, color: simulated ? "#6a1b9a" : "#c62828",
      weight: 2, dashArray: simulated ? "8 6" : null, fillColor: simulated ? "#6a1b9a" : "#c62828",
      fillOpacity: simulated ? 0.08 : 0.2 });
    circle.bindTooltip(`${simulated ? "DRILL: " : ""}${h.headline || h.kind}`);
    circle.addTo(layers.hazards);
    if (simulated) L.marker([h.lat, h.lon], { icon: L.divIcon({ className: "", html: '<span class="drill-label">DRILL</span>' }) })
      .addTo(layers.hazards);
  }
}

const crewMarkers = new Map(); // crew_id -> {marker, p, v, at}
function drawCrews(rows) {
  const seen = new Set();
  for (const c of rows) {
    seen.add(c.crew_id);
    const [p0, p1] = c.telemetry || [];
    const here = p0 || c;
    let v = [0, 0];
    if (p0 && p1 && p0.ts !== p1.ts) {
      const dt = (Date.parse(p0.ts) - Date.parse(p1.ts)) / 1000;
      if (dt > 0) v = [(p0.lat - p1.lat) / dt, (p0.lon - p1.lon) / dt];
    }
    let entry = crewMarkers.get(c.crew_id);
    if (!entry) {
      const marker = L.marker([here.lat, here.lon], { icon: L.divIcon({ className: "", html: '<div class="crew-icon"></div>', iconSize: [14, 14] }) });
      marker.addTo(layers.crews);
      entry = { marker };
      crewMarkers.set(c.crew_id, entry);
    }
    Object.assign(entry, { p: [here.lat, here.lon], v, at: performance.now() });
    entry.marker.bindTooltip(`${c.crew_id} ${CREW_TYPES[c.type] || c.type}: ${c.status}${c.assigned_facility_id ? " to " + c.assigned_facility_id : ""}`);
  }
  for (const [id, e] of crewMarkers) if (!seen.has(id)) { layers.crews.removeLayer(e.marker); crewMarkers.delete(id); }
}
// Slide each crew along its last telemetry velocity between polls, capped so a stalled feed does not fly off.
function animate() {
  const now = performance.now();
  for (const e of crewMarkers.values()) {
    const s = Math.min((now - e.at) / 1000, EXTRAPOLATE_MAX_S);
    e.marker.setLatLng([e.p[0] + e.v[0] * s, e.p[1] + e.v[1] * s]);
  }
  requestAnimationFrame(animate);
}

function drawShelters(rows) {
  layers.shelters.clearLayers();
  for (const s of rows) {
    const free = s.capacity ? s.available_spaces / s.capacity : 0;
    const ring = L.circleMarker([s.lat, s.lon], { radius: 6 + 10 * free, color: free === 0 ? "#c62828" : "#00838f",
      weight: 4, fillOpacity: 0.05 });
    ring.bindTooltip(`${s.name}: ${s.available_spaces} of ${s.capacity} spaces available`);
    ring.addTo(layers.shelters);
  }
}

function drawZones(rows) {
  fillPanel($("zones"), rows.map((z) => {
    const t = el("div", null, "tile");
    t.append(el("b", "Zone " + z.nws_zone),
      `High-risk facilities: ${z.facilities_high ?? 0} (drill ${z.drill_facilities_high ?? 0}, real ${z.real_facilities_high ?? 0})`,
      el("br"), `Watch: ${z.facilities_watch ?? 0}, people exposed: ${z.people_exposed ?? 0}`,
      el("br"), `Crews available: ${z.crews_available ?? 0}, shelter spaces: ${z.shelter_spaces ?? 0}`);
    return t;
  }), "No zone impact computed yet.");
}

async function decide(d, action) {
  const r = await fetch("/api/decisions", { method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ action, dispatch_id: d.dispatch_id, crew_id: d.crew_id, facility_id: d.facility_id, is_drill: !!d.is_drill }) });
  $("status").textContent = r.ok ? `${action} recorded for ${d.dispatch_id}` : "Decision failed: " + r.status;
}
// Rows arrive grouped by facility, newest first (console.py sort_dispatches), so a replacement sits above the card it supersedes.
function drawDispatches(rows) {
  const shown = new Set(rows.map((d) => d.dispatch_id));
  fillPanel($("dispatches"), rows.map((d) => {
    const superseded = d.status === "SUPERSEDED";
    const c = el("div", null, superseded ? "card superseded" : "card");
    c.id = "dispatch-" + d.dispatch_id;
    c.append(el("b", `${d.facility_id}: crew ${d.crew_id}, ${d.eta_min} min away`), ...drillTag(d), el("br"),
      el("span", d.status, "status-" + String(d.status).toLowerCase()),
      d.shelter_id ? `, shelter ${d.shelter_id}` : "", el("br"), el("span", d.reason || "", "why"));
    if (superseded && d.superseded_by) {
      // The replacement can be missing from this poll (not yet in Lightning, or past the 200-row window): no dead link.
      let ref = el("span", "replaced by " + d.superseded_by, "replaced-by");
      if (shown.has(d.superseded_by)) {
        ref = el("a", ref.textContent, "replaced-by");
        ref.href = "#dispatch-" + encodeURIComponent(d.superseded_by);
        ref.onclick = (e) => { e.preventDefault(); document.getElementById("dispatch-" + d.superseded_by)?.scrollIntoView({ block: "nearest" }); };
      }
      c.append(el("br"), ref);
    }
    if (d.status === "OFFERED") {
      c.append(el("br"));
      for (const a of ["ACCEPT", "REJECT"]) { const b = el("button", a); b.onclick = () => decide(d, a); c.append(b); }
    }
    return c;
  }), "No dispatch recommendations yet.");
}
function drawSitreps(rows) {
  fillPanel($("sitreps"), rows.map((s) => {
    const c = el("div", null, "card");
    c.append(el("b", "Zone " + s.nws_zone), ...drillTag(s), el("br"), s.text || "");
    return c;
  }), "No situation reports yet.");
}

async function poll() {
  try {
    const [state, zones, hazards, crews, shelters, dispatches, sitreps, drill] = await Promise.all(
      ["state", "zones", "hazards", "crews", "shelters", "dispatches", "sitreps", "drill"].map((n) => get("/api/" + n)));
    drawFacilities(state); drawZones(zones); drawHazards(hazards); drawCrews(crews); drawShelters(shelters);
    drawDispatches(dispatches); drawSitreps(sitreps);
    $("drill-banner").hidden = !drill.active;
    $("attribution").hidden = !hazards.some((h) => !h.is_drill && h.source !== "SIMULATED");
    $("status").textContent = "updated " + new Date().toLocaleTimeString();
  } catch (e) { $("status").textContent = "update failed: " + e.message; }
}
poll(); setInterval(poll, POLL_MS); requestAnimationFrame(animate);
