"use strict";
// Polls the console backend every 5 s (its cache absorbs the rate) and redraws the map and panels.
const POLL_MS = 5000, EXTRAPOLATE_MAX_S = 6;
const COLORS = { OK: "#2e8b57", WATCH: "#d9a400", HIGH: "#c62828" };
// Display words only; the data keeps OK/WATCH/HIGH and criticality 1-3. "Watch" means "hazard possible" in NWS
// alerts, and NIMS numbers EOC activation levels 1-3 with 1 the highest, so neither raw value is shown.
const RISK_WORDS = { OK: "Normal", WATCH: "Elevated", HIGH: "High" };
const PRIORITY_WORDS = { 1: "Critical", 2: "Important", 3: "Standard" };
const FACILITY_TYPES = { SUBSTATION: "Substation", PUMP_STATION: "Pump station", DEPOT: "Depot", CLINIC: "Clinic",
  SCHOOL: "School", BRIDGE: "Bridge", SHELTER: "Shelter site" };
const CREW_TYPES = { STRUCTURAL: "Structural crew", UTILITY: "Utility crew", MEDICAL: "Medical crew" };
// Only zones whose area the repo itself establishes (docs/data-model.md, the drill's epicenters); the facility seed
// mixes counties inside one zone code, so an unlisted code is shown alone rather than guessed.
const ZONE_AREAS = { WAZ315: "Seattle area", WAZ316: "Tacoma area", WAZ317: "Olympia area" };
const OPEN_STATUSES = ["OFFERED", "ACCEPTED"];

const map = L.map("map").setView([47.45, -122.45], 9);
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
  maxZoom: 18, attribution: "&copy; OpenStreetMap contributors" }).addTo(map);
// Facility markers get their own pane above the overlay pane: a hazard ring or shelter ring is drawn after them and
// its fill swallows every click and tooltip on the facilities inside it, which is exactly where the action is.
map.createPane("facilities").style.zIndex = 450;
const layers = { facilities: L.layerGroup().addTo(map), hazards: L.layerGroup().addTo(map),
  crews: L.layerGroup().addTo(map), shelters: L.layerGroup().addTo(map), focus: L.layerGroup().addTo(map) };

const $ = (id) => document.getElementById(id);
function el(tag, text, cls) { const e = document.createElement(tag); if (text != null) e.textContent = text; if (cls) e.className = cls; return e; }
async function get(path) { const r = await fetch(path); if (!r.ok) throw new Error(path + " " + r.status); return r.json(); }
function fillPanel(node, items, emptyText) {
  node.replaceChildren(...(items.length ? items : [el("div", emptyText, "empty")]));
}
const words = (code) => String(code ?? "").toLowerCase().replace(/_/g, " ");
const zoneLabel = (z) => ZONE_AREAS[z] ? `${ZONE_AREAS[z]} (${z})` : z;
// Lightning timestamps are UTC without a zone suffix ("2026-12-12 01:59:43.000000"); the drill's tests use "...Z".
function ms(t) {
  if (!t) return NaN;
  const s = String(t).replace(" ", "T");
  return Date.parse(/Z$|[+-]\d\d:\d\d$/.test(s) ? s : s + "Z");
}
const clock = (t) => new Date(t).toISOString().slice(11, 19) + " UTC";
// Name lookups refreshed every poll, so cards and tooltips read as names rather than IDs.
const lookup = { facilities: new Map(), shelters: new Map(), crews: new Map() };
const facilityName = (id) => lookup.facilities.get(id)?.name || id;
function drillTag(row) { return row.is_drill ? [" ", el("span", "DRILL", "drill-tag")] : []; }

function drawFacilities(rows) {
  layers.facilities.clearLayers();
  lookup.facilities = new Map(rows.map((f) => [f.facility_id, f]));
  for (const f of rows) {
    const m = L.circleMarker([f.lat, f.lon], { radius: f.risk === "HIGH" ? 9 : 6, color: "#fff", weight: 1,
      fillColor: COLORS[f.risk] || "#777", fillOpacity: 0.9, pane: "facilities" });
    m.bindTooltip(`${f.name} (${FACILITY_TYPES[f.type] || f.type}) risk: ${RISK_WORDS[f.risk] || words(f.risk)}${f.is_drill ? " [DRILL]" : ""}`);
    m.on("click", () => pinFacility(f.facility_id));
    m.addTo(layers.facilities);
  }
}

// Same exposure rule as the data model: radius_km = 10 ^ (0.5 * magnitude - 1.55).
const ringKm = (h) => h.kind === "QUAKE" && h.magnitude != null ? Math.pow(10, 0.5 * h.magnitude - 1.55) : 5;
function drawHazards(rows) {
  layers.hazards.clearLayers();
  for (const h of rows) {
    if (h.lat == null || h.lon == null) continue;
    const km = ringKm(h);
    const simulated = h.source === "SIMULATED" || h.is_drill;
    const circle = L.circle([h.lat, h.lon], { radius: km * 1000, color: simulated ? "#6a1b9a" : "#c62828",
      weight: 2, dashArray: simulated ? "8 6" : null, fillColor: simulated ? "#6a1b9a" : "#c62828",
      fillOpacity: simulated ? 0.08 : 0.2 });
    circle.bindTooltip(`${simulated ? "DRILL: " : ""}${h.headline || h.kind}`);
    circle.addTo(layers.hazards);
    // On the ring's north edge, not its centre, where it would sit on top of the facility markers it exposes.
    if (simulated) L.marker([h.lat + km / 111.32, h.lon], { interactive: false,
      icon: L.divIcon({ className: "", iconSize: [0, 0], html: '<span class="drill-label">DRILL</span>' }) }).addTo(layers.hazards);
  }
}

// A route line per crew buries the map in long crossing dashes, so only the card under the pointer (or pinned by a
// click on the card or its marker) draws lines. Most cards are still awaiting a decision and have no assigned crew, so
// the facility is always ringed and each crew on offer gets a line of its own style; a card must never look inert.
const focus = { hover: null, pinned: null };
let focusRing = null, ringFor = null;
const offeredAt = new Map(); // facility_id -> crew_ids with an open offer there, rebuilt with the cards
function setPinned(fid) {
  focus.pinned = fid;
  for (const c of document.querySelectorAll("#dispatches .card[data-facility]")) c.classList.toggle("pinned", c.dataset.facility === fid);
}
// A facility without a card keeps its tooltip and nothing else. The card is found in the DOM, not in the data, so
// "has a card" means what the operator can see.
function pinFacility(fid) {
  const card = [...document.querySelectorAll("#dispatches .card[data-facility]")].find((c) => c.dataset.facility === fid);
  if (!card) return;
  setPinned(fid);
  card.scrollIntoView({ block: "nearest" });
}
const crewMarkers = new Map(); // crew_id -> {marker, route, target, fid, p, v, at}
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
    const target = c.status !== "AVAILABLE" && lookup.facilities.get(c.assigned_facility_id);
    Object.assign(entry, { p: [here.lat, here.lon], v, at: performance.now(), target: target ? [target.lat, target.lon] : null,
      fid: target ? c.assigned_facility_id : null });
    entry.marker.bindTooltip(`${CREW_TYPES[c.type] || c.type} ${c.crew_id}: ${words(c.status)}${target ? " to " + target.name : ""}`);
  }
  for (const [id, e] of crewMarkers) if (!seen.has(id)) {
    layers.crews.removeLayer(e.marker); if (e.route) layers.crews.removeLayer(e.route); if (e.offer) layers.crews.removeLayer(e.offer); crewMarkers.delete(id);
  }
}
// Slide each crew along its last telemetry velocity between polls, capped so a stalled feed does not fly off.
function animate() {
  const now = performance.now();
  const fid = focus.hover || focus.pinned;
  if (fid !== ringFor) {
    if (focusRing) layers.focus.removeLayer(focusRing);
    const f = fid && lookup.facilities.get(fid);
    focusRing = f ? L.circleMarker([f.lat, f.lon], { radius: 16, color: "#1565c0", weight: 3, fill: false, interactive: false }).addTo(layers.focus) : null;
    ringFor = fid;
  }
  for (const [id, e] of crewMarkers) {
    const s = Math.min((now - e.at) / 1000, EXTRAPOLATE_MAX_S);
    const at = [e.p[0] + e.v[0] * s, e.p[1] + e.v[1] * s];
    e.marker.setLatLng(at);
    const want = e.target && e.fid === (focus.hover || focus.pinned);
    if (want && !e.route) e.route = L.polyline([], { color: "#1565c0", weight: 2, dashArray: "4 6", interactive: false }).addTo(layers.crews);
    if (!want && e.route) { layers.crews.removeLayer(e.route); e.route = null; }
    if (e.route) e.route.setLatLngs([at, e.target]);
    // Orange and finer than the blue route of an assigned crew: an offer is not a commitment. Skipped when this crew's
    // assigned route already runs to the same facility.
    const offerTo = fid && !want && offeredAt.get(fid)?.includes(id) && lookup.facilities.get(fid);
    if (offerTo && !e.offer) e.offer = L.polyline([], { color: "#ef6c00", weight: 2, dashArray: "2 8", interactive: false }).addTo(layers.crews);
    if (!offerTo && e.offer) { layers.crews.removeLayer(e.offer); e.offer = null; }
    if (e.offer) e.offer.setLatLngs([at, [offerTo.lat, offerTo.lon]]);
  }
  requestAnimationFrame(animate);
}

function drawShelters(rows) {
  layers.shelters.clearLayers();
  lookup.shelters = new Map(rows.map((x) => [x.shelter_id, x]));
  for (const s of rows) {
    const free = s.capacity ? s.available_spaces / s.capacity : 0;
    const ring = L.circleMarker([s.lat, s.lon], { radius: 6 + 10 * free, color: free === 0 ? "#757575" : "#00838f",
      weight: 4, fillOpacity: 0.05 });
    ring.bindTooltip(`${s.name}: ${s.available_spaces} of ${s.capacity} spaces available`);
    ring.addTo(layers.shelters);
  }
}

function drawZones(rows) {
  // A zone with nothing HIGH or WATCH is noise; the rest read as one line each, most people exposed first.
  const busy = rows.filter((z) => (z.facilities_high ?? 0) + (z.facilities_watch ?? 0) > 0)
    .sort((x, y) => (y.people_exposed ?? 0) - (x.people_exposed ?? 0));
  fillPanel($("zones"), busy.map((z) => {
    const t = el("div", null, "zone-row");
    t.append(el("b", zoneLabel(z.nws_zone)),
      ` ${z.facilities_high ?? 0} high, ${z.facilities_watch ?? 0} elevated, ${(z.people_exposed ?? 0).toLocaleString("en-US")} people in affected area, ` +
      `${z.crews_available ?? 0} crews free, ${z.shelter_spaces ?? 0} shelter spaces`, ...drillTag(z));
    return t;
  }), "No zone has facilities at risk.");
}

const cmp = (a, b) => (a < b ? -1 : a > b ? 1 : 0);
// Facility+event groups. Rank 0 needs a decision, 1 is open but a crew is already working the facility, 2 is
// fully superseded; then the most critical facility, the quickest first option, the earliest card, facility id.
function groupDispatches(rows) {
  const groups = new Map();
  for (const d of rows) {
    const k = d.facility_id + ">" + d.event_id;
    if (!groups.has(k)) groups.set(k, { key: k, facility_id: d.facility_id, event_id: d.event_id, rows: [] });
    groups.get(k).rows.push(d);
  }
  const list = [...groups.values()];
  for (const g of list) {
    g.rows.sort((x, y) => (x.option_n ?? 0) - (y.option_n ?? 0));
    g.open = g.rows.some((d) => OPEN_STATUSES.includes(d.status));
    g.handled = g.rows.some((d) => d.status !== "SUPERSEDED" && crewWorking(d));
    g.rank = !g.open ? 2 : g.handled ? 1 : 0;
    g.criticality = lookup.facilities.get(g.facility_id)?.criticality ?? 99;
    const lead = g.rows.find((d) => d.option_n === 1) || g.rows[0];
    g.eta = lead.eta_min ?? Infinity;
    g.first = Math.min(...g.rows.map((d) => ms(d.recommended_at)).filter((t) => !isNaN(t)), Infinity);
  }
  return list.sort((a, b) => (a.rank - b.rank) || (a.criticality - b.criticality) || (a.eta - b.eta) ||
    (a.first - b.first) || cmp(a.facility_id, b.facility_id));
}
// The dispatches table never learns that a crew arrived; the crews table does, so the card is read against it.
function crewWorking(d) {
  const c = lookup.crews.get(d.crew_id);
  return !!c && c.status !== "AVAILABLE" && c.assigned_facility_id === d.facility_id;
}

// Survives the 5 s redraw, which rebuilds every card. Nothing reads the decisions topic yet, so "sent" is as far as it goes.
const decided = new Map(); // dispatch_id -> action
async function decide(d, action) {
  const r = await fetch("/api/decisions", { method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ action, dispatch_id: d.dispatch_id, crew_id: d.crew_id, facility_id: d.facility_id, is_drill: !!d.is_drill }) });
  if (r.ok) { decided.set(d.dispatch_id, action); drawDispatches(lastDispatches); }
  else $("status").textContent = "Decision failed: " + r.status;
}
const optionLabel = (n) => n === 1 ? "Recommended crew" : n === 2 ? "Alternate crew" : "Option " + n;
const chip = (text, cls) => el("span", text, "chip " + cls);
// ctx: crew_id -> open cards offering it; taken: crews accepted on some card in this browser.
function optionRow(d, shown, ctx) {
  const superseded = d.status === "SUPERSEDED";
  const row = el("div", null, superseded ? "option superseded" : "option");
  row.id = "dispatch-" + d.dispatch_id;
  const shelter = d.shelter_id ? `, shelter: ${lookup.shelters.get(d.shelter_id)?.name || d.shelter_id}` : "";
  const crew = lookup.crews.get(d.crew_id);
  row.append(el("span", optionLabel(d.option_n), "opt-label"),
    ` ${CREW_TYPES[crew?.type] || "Crew"} ${d.crew_id}, ${d.eta_min} min away${shelter}`);
  if (d.status !== "OFFERED") row.append(" ", el("span", words(d.status), "status-" + String(d.status).toLowerCase()));
  if (!superseded && crewWorking(d)) row.append(" ", chip("Crew " + words(crew.status), "working"));
  if (!superseded && d.shelter_id && lookup.shelters.get(d.shelter_id)?.available_spaces === 0) row.append(" ", chip("shelter full", "warn"));
  if (d.status === "OFFERED" && !crewWorking(d)) {
    const others = (ctx.offered.get(d.crew_id) || []).filter((g) => g !== d.facility_id);
    if (ctx.taken.get(d.crew_id) && ctx.taken.get(d.crew_id) !== d.facility_id) row.append(" ", chip("crew taken", "warn"));
    else if (others.length) row.append(" ", chip("also offered for " + facilityName(others[0]) + (others.length > 1 ? ` +${others.length - 1}` : ""), "note"));
  }
  if (superseded && d.superseded_by) {
    // The replacement can be missing from this poll (not yet in Lightning, or past the 200-row window): no dead link.
    let ref = el("span", "replaced by " + d.superseded_by, "replaced-by");
    if (shown.has(d.superseded_by)) {
      ref = el("a", ref.textContent, "replaced-by");
      ref.href = "#dispatch-" + encodeURIComponent(d.superseded_by);
      ref.onclick = (e) => { e.preventDefault(); document.getElementById("dispatch-" + d.superseded_by)?.scrollIntoView({ block: "nearest" }); };
    }
    row.append(" ", ref);
  }
  return row;
}
// One control line per card: the options share a reason and the operator picks one crew, so a line per option doubles the card.
function decisionLine(g, ctx) {
  const offered = g.rows.filter((d) => d.status === "OFFERED");
  if (!offered.length || g.handled) return null;
  const tag = offered.some((d) => d.is_drill) ? " (DRILL)" : "";
  const box = el("div", null, "decide");
  const sent = offered.filter((d) => decided.has(d.dispatch_id));
  if (sent.length) {
    const d = sent[0];
    const what = decided.get(d.dispatch_id) === "ACCEPT" ? `accept ${optionLabel(d.option_n).toLowerCase()}` : "reject";
    box.append(el("span", `Sent: ${what}${tag}`, "sent"));
    return box;
  }
  box.append(el("div", "Record decision" + tag + ":", "decide-label"));
  const btns = el("div", null, "decide-btns");
  // Reject goes against the lead (lowest-numbered) offer; the POST payload is per dispatch key either way.
  const act = (d, action, text, disabled) => { const b = el("button", text); b.disabled = !!disabled; b.onclick = () => decide(d, action); btns.append(b); };
  for (const d of offered) {
    const t = ctx.taken.get(d.crew_id);
    act(d, "ACCEPT", d.option_n === 1 ? "Accept recommended" : d.option_n === 2 ? "Accept alternate" : "Accept " + d.option_n, t && t !== d.facility_id);
  }
  act(offered[0], "REJECT", "Reject");
  box.append(btns);
  return box;
}
let lastDispatches = [];
function drawDispatches(rows) {
  lastDispatches = rows;
  const shown = new Set(rows.map((d) => d.dispatch_id));
  const groups = groupDispatches(rows);
  const ctx = { offered: new Map(), taken: new Map() };
  const byId = new Map(rows.map((d) => [d.dispatch_id, d]));
  for (const g of groups) if (g.rank === 0) for (const d of g.rows) if (d.status === "OFFERED") {
    if (!ctx.offered.has(d.crew_id)) ctx.offered.set(d.crew_id, []);
    ctx.offered.get(d.crew_id).push(d.facility_id);
  }
  for (const [id, action] of decided) if (action === "ACCEPT" && byId.has(id)) ctx.taken.set(byId.get(id).crew_id, byId.get(id).facility_id);
  offeredAt.clear();
  for (const g of groups) for (const d of g.rows) if (d.status === "OFFERED" && !crewWorking(d)) {
    if (!offeredAt.has(d.facility_id)) offeredAt.set(d.facility_id, []);
    offeredAt.get(d.facility_id).push(d.crew_id);
  }
  fillPanel($("dispatches"), groups.map((g) => {
    const f = lookup.facilities.get(g.facility_id);
    const c = el("div", null, "card" + (g.open ? "" : " superseded") + (focus.pinned === g.facility_id ? " pinned" : ""));
    c.id = "card-" + g.key;
    c.dataset.facility = g.facility_id;
    c.onmouseenter = () => { focus.hover = g.facility_id; };
    c.onmouseleave = () => { focus.hover = null; };
    c.onclick = (e) => { if (e.target.tagName !== "BUTTON") { setPinned(focus.pinned === g.facility_id ? null : g.facility_id); } };
    // The reply carries one reason for both options, so it is shown once, from the best live option.
    const lead = g.rows.find((d) => d.status !== "SUPERSEDED") || g.rows[0];
    const head = el("div", null, "card-head");  // chip first so it can never wrap alone under a long name
    head.append(...(g.rows.some((d) => d.is_drill) ? [el("span", "DRILL", "drill-tag")] : []),
      ...(f ? [chip("Priority: " + (PRIORITY_WORDS[f.criticality] || f.criticality), "crit"), chip(FACILITY_TYPES[f.type] || f.type, "type")] : []),
      el("b", f?.name || g.facility_id, "card-title"),
      ...(f?.occupancy ? [el("span", `${f.occupancy.toLocaleString("en-US")} people`, "meta")] : []));
    c.append(head, el("div", lead.reason || "", "why"), ...g.rows.map((d) => optionRow(d, shown, ctx)), ...[decisionLine(g, ctx)].filter(Boolean));
    return c;
  }), "No agent recommendations yet.");
}
function drawSitreps(rows) {
  $("sitreps-panel").hidden = !rows.length;
  fillPanel($("sitreps"), rows.map((s) => {
    const c = el("div", null, "card");
    c.append(el("b", zoneLabel(s.nws_zone)), ...drillTag(s), el("br"), s.text || "");
    return c;
  }), "No situation reports yet.");
}

// The headline numbers come from rows the console already fetched, so they never disagree with the panels below.
function drawHeadline(state, zones, crews, shelters, dispatches) {
  const high = state.filter((f) => f.risk === "HIGH");
  const live = new Set(dispatches.filter((d) => d.status !== "SUPERSEDED").map((d) => d.facility_id));
  const covered = new Set(crews.filter((c) => c.status !== "AVAILABLE").map((c) => c.assigned_facility_id));
  const unassigned = high.filter((f) => !covered.has(f.facility_id));
  const tiles = [["High-risk facilities", high.length],
    ["People in affected area (est.)", zones.reduce((n, z) => n + (z.people_exposed ?? 0), 0).toLocaleString("en-US")],
    ["Awaiting decision", unassigned.filter((f) => live.has(f.facility_id)).length],
    ["No recommendation yet", unassigned.filter((f) => !live.has(f.facility_id)).length],
    ["Crews assigned", `${crews.filter((c) => c.status !== "AVAILABLE").length} of ${crews.length}`],
    ["Shelter spaces free", shelters.reduce((n, x) => n + (x.available_spaces ?? 0), 0).toLocaleString("en-US")]];
  // No "first recommendation after the quake" tile: it needs the time a card was written, and the dispatches table
  // only carries recommended_at, which is when the facility turned HIGH.
  $("headline").replaceChildren(...tiles.map(([label, value]) => {
    const t = el("div", null, "kpi");
    t.append(el("b", String(value)), el("span", label));
    return t;
  }));
}

// A <details> so the operator can fold it: at 1280 px an open legend sits on top of markers.
const legend = L.control({ position: "bottomleft" });
legend.onAdd = () => {
  const d = L.DomUtil.create("details", "legend");
  d.open = window.innerWidth >= 1500;
  d.innerHTML = "<summary>Legend</summary>" +
    '<div><i class="dot ok"></i>Normal <i class="dot watch"></i>Elevated <i class="dot high"></i>High risk</div>' +
    '<div><i class="sw solid"></i>Real hazard <i class="sw drill"></i>Simulated hazard (DRILL)</div>' +
    '<div><i class="crew-sw"></i>Response crew <i class="route-sw"></i>Route of an assigned crew <i class="offer-sw"></i>Crew on offer (hover or click a card)</div>' +
    '<div><i class="ring-sw"></i>Shelter (bigger ring = more space, grey = full)</div>';
  L.DomEvent.disableClickPropagation(d);
  return d;
};
legend.addTo(map);

// Refit only when this set changes (HIGH facilities, hazard rings), so the operator's own panning survives the 5 s
// polls. Shelters are left out: the ones on open cards sit far from the cluster and zoom the map out to the region.
let fitKey = "";
function fitMap(state, hazards) {
  const high = state.filter((f) => f.risk === "HIGH");
  const rings = hazards.filter((h) => h.lat != null && h.lon != null);
  const key = [high.map((f) => f.facility_id).sort(), rings.map((h) => h.event_id).sort()].join("|");
  if (key === fitKey) return;
  fitKey = key;
  if (!high.length) return;
  const bounds = L.latLngBounds(high.map((f) => [f.lat, f.lon]));
  for (const h of rings) bounds.extend(L.circle([h.lat, h.lon], { radius: ringKm(h) * 1000 }).getBounds());
  map.fitBounds(bounds, { padding: [30, 30], maxZoom: 12 });
}

function newest(...lists) {
  let best = NaN;
  for (const [rows, ...cols] of lists) for (const r of rows) for (const c of cols) { const t = ms(r[c]); if (t > (best || -Infinity)) best = t; }
  return best;
}

async function poll() {
  try {
    const [state, zones, hazards, crews, shelters, dispatches, sitreps, drill] = await Promise.all(
      ["state", "zones", "hazards", "crews", "shelters", "dispatches", "sitreps", "drill"].map((n) => get("/api/" + n)));
    lookup.crews = new Map(crews.map((c) => [c.crew_id, c]));
    drawFacilities(state); drawZones(zones); drawHazards(hazards); drawShelters(shelters); drawCrews(crews);
    drawDispatches(dispatches); drawSitreps(sitreps); drawHeadline(state, zones, crews, shelters, dispatches);
    fitMap(state, hazards);
    $("drill-banner").hidden = !drill.active;
    $("attribution").hidden = !hazards.some((h) => !h.is_drill && h.source !== "SIMULATED");
    // The newest timestamp in the data, not the browser clock: it shows how stale the once-a-minute Flink commit is.
    const asOf = newest([state, "updated_at"], [zones, "updated_at"], [crews, "as_of"], [shelters, "as_of"], [dispatches, "recommended_at"]);
    $("status").textContent = "Served live from Lightning Tables" + (isNaN(asOf) ? "" : " \u00b7 data as of " + clock(asOf));
  } catch (e) { $("status").textContent = "update failed: " + e.message; }
}
poll(); setInterval(poll, POLL_MS); requestAnimationFrame(animate);
