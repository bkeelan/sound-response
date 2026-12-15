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
const RISK_RADIUS = { OK: 5, WATCH: 7, HIGH: 10 }; // size carries risk as well as colour
const ZONE_AREAS = { WAZ315: "Seattle area", WAZ316: "Tacoma area", WAZ317: "Olympia area" };
const OPEN_STATUSES = ["OFFERED", "ACCEPTED"];

// Read when used, not once: the setting can change while the page is open.
const reducedMotion = () => window.matchMedia("(prefers-reduced-motion: reduce)").matches;
const map = L.map("map", { zoomAnimation: !reducedMotion(), fadeAnimation: !reducedMotion(),
  markerZoomAnimation: !reducedMotion() }).setView([47.45, -122.45], 9);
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
const zoneLabel = (z) => ZONE_AREAS[z] ? `${ZONE_AREAS[z]} (${z})` : `Other area (${z})`;
// Lightning timestamps are UTC without a zone suffix ("2026-12-12 01:59:43.000000"); the drill's tests use "...Z".
function ms(t) {
  if (!t) return NaN;
  const s = String(t).replace(" ", "T");
  return Date.parse(/Z$|[+-]\d\d:\d\d$/.test(s) ? s : s + "Z");
}
// Display only: the agent's reply keeps raw ids and "criticality-N"; the data is untouched.
function readableReason(text) {
  return String(text || "")
    // Not preceded by a word character or "-" (so "X-S-1" is left alone) and skipped when the agent already wrote
    // "Name (S-1)", which would otherwise render as "Name (Name (S-1))". An unknown id stays raw.
    .replace(/(?<![\w-])S-\d+\b/g, (id, at, whole) => (whole[at - 1] === "(" && whole[at + id.length] === ")") || !lookup.shelters.has(id)
      ? id : `${lookup.shelters.get(id).name} (${id})`)
    .replace(/\bcriticality-([123])\b/gi, (m, n) => PRIORITY_WORDS[n]);
}
// When the hazard row is gone (an expired drill event), the id still says which event: "DRILL-QUAKE-1-20260115T1800" -> "Quake 1".
// Sensor anomaly ids carry the run and the facility: "DRILL-SENSOR-20261213T2042-F-097". The run is a timestamp, so
// the facility id (letter, dash, digits) is whatever follows it. The run is yyyyMMddTHHmmss; older ids carry HHmm only.
const SENSOR_ID = /^(?:DRILL-)?SENSOR-([^-]+)-(.+)$/;
const sensorLabel = (id) => { const m = SENSOR_ID.exec(String(id)); return m ? `Bridge sensor anomaly at ${facilityName(m[2])}` : null; };
const eventLabel = (id) => {
  const s = sensorLabel(id); if (s) return s;
  const t = String(id).replace(/^DRILL-/, "").replace(/-\d{8}T\d{4}(?:\d{2})?$/, "").replace(/[-_]+/g, " ").toLowerCase(); return t.charAt(0).toUpperCase() + t.slice(1);
};
const KIND_LABELS = { SENSOR: "bridge sensor anomaly" };
const kindLabel = (kind) => KIND_LABELS[kind] || words(kind);
const clock = (t) => new Date(t).toISOString().slice(11, 19) + " UTC";
// Name lookups refreshed every poll, so cards and tooltips read as names rather than IDs.
const lookup = { facilities: new Map(), shelters: new Map(), crews: new Map(), hazards: new Map() };
const facilityName = (id) => lookup.facilities.get(id)?.name || id;
// For the one-line "Same crew also recommended at" note only: drops a generic suffix when no other facility name starts with what is
// left ("Sandpiper Cove" would be ambiguous if a "Sandpiper Cove Substation" existed). The full name goes in a title.
// Shelters keep their suffix: "Umber" alone does not read as a place people are sent.
const GENERIC_SUFFIX = / Health Clinic$/;
function shortName(id) {
  const name = facilityName(id), short = name.replace(GENERIC_SUFFIX, "");
  if (short === name) return name;
  for (const f of lookup.facilities.values()) if (f.name !== name && (f.name === short || f.name.startsWith(short + " "))) return name;
  return short;
}
function drillTag(row) { return row.is_drill ? [" ", el("span", "DRILL", "drill-tag")] : []; }

// Two lines, not one long one: the facility, then the sensor reading when there is one (the risk word is on line one).
function facilityTip(f, why) {
  const tip = el("div");
  tip.append(`${f.name} (${FACILITY_TYPES[f.type] || f.type}) risk: ${RISK_WORDS[f.risk] || words(f.risk)}${f.is_drill ? " [DRILL]" : ""}`);
  if (why) tip.append(document.createElement("br"), why.detail);
  return tip;
}
// A flagged bridge also gets a square outline (a shape, so colour is not the only cue) that is a real, focusable
// control: Leaflet gives an L.marker tabindex 0 and turns Enter into a click. A poll redraws every marker, so a focused
// one is found again by facility id and refocused or the keyboard user would lose their place every 5 s.
const flagEls = new Map();
function drawFacilities(rows) {
  const kept = [...flagEls].find(([, e]) => e === document.activeElement)?.[0];
  layers.facilities.clearLayers(); flagEls.clear();
  lookup.facilities = new Map(rows.map((f) => [f.facility_id, f]));
  for (const f of rows) {
    const m = L.circleMarker([f.lat, f.lon], { radius: RISK_RADIUS[f.risk] || 5, color: "#fff", weight: 1,
      fillColor: COLORS[f.risk] || "#777", fillOpacity: 0.9, pane: "facilities", interactive: !sensorReason(f) });
    const why = sensorReason(f);
    const open = () => { pinFacility(f.facility_id); selectFacility(f.facility_id); }; // pinFacility ignores a facility with no card
    // A flagged bridge's square (below) takes the pointer and the tooltip; two stacked tooltips would show otherwise.
    if (!why) { m.bindTooltip(() => facilityTip(f, null)); m.on("click", open); }
    m.addTo(layers.facilities);
    if (!why) continue;
    const sq = L.marker([f.lat, f.lon], { pane: "facilities", keyboard: true,
      icon: L.divIcon({ className: "sensor-flag-icon", iconSize: [26, 26] }) });
    sq.bindTooltip(() => facilityTip(f, why));
    sq.on("click", open);
    sq.addTo(layers.facilities);
    const node = sq.getElement();
    node.setAttribute("aria-label", `Bridge sensor reading (SIMULATED): ${f.name}`);
    // Own key handler rather than Leaflet's keypress-to-click, so Enter and Space both work and one press opens once.
    node.addEventListener("keydown", (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); e.stopPropagation(); open(); } });
    flagEls.set(f.facility_id, node);
    if (f.facility_id === kept) node.focus({ preventScroll: true });
  }
}

// A facility's live sensor hazard. The top hazard is not enough: a sensor reading that raises the quake's exposure to
// High makes the quake the top event while the bridge's own SENSOR hazard is still live, and the reading is the
// evidence the operator wants. The hazard list already drops EXPIRED events; the check here is for a stale lookup.
// A rerun leaves older runs live too, and the run id is a timestamp, so the greatest event id is the newest run.
function liveSensorHazard(f) {
  let found = f.top_kind === "SENSOR" ? lookup.hazards.get(f.top_event_id) : null;
  if (found) return found;
  for (const h of lookup.hazards.values())
    if (h.kind === "SENSOR" && h.facility_id === f.facility_id && h.severity !== "EXPIRED" && (!found || h.event_id > found.event_id)) found = h;
  return found || null;
}
// A bridge's sensor anomaly, parsed from the SENSOR hazard's own headline (a quake's reason never gets this wording):
// "DRILL: Bridge sensor anomaly: 0.13 g, above its normal band of under 0.04 g (model)" when only the model flagged it,
// "... 0.57 g, above the 0.20 g alarm level" when the fixed rule did. Rows recorded before the wording change say
// "0.13 g vs expected under 0.04 g (model)" and "over the 0.20 g threshold"; they read the same here. The panel title
// is built from the numbers, so both wordings render the guide's strings, and an unparseable headline shows as written.
function sensorReason(f) {
  const h = liveSensorHazard(f);
  if (!h) return null;
  const m = /anomaly:\s*(.*?)\s*(?:\((threshold|model)\))?\s*$/i.exec(h.headline || "");
  const drill = h.is_drill || h.source === "SIMULATED";
  const reading = /^([\d.]+) g/.exec(m?.[1] ?? "")?.[1];
  const band = /under ([\d.]+) g/.exec(m?.[1] ?? "")?.[1];
  const alarm = /the ([\d.]+) g (?:alarm level|threshold)/.exec(m?.[1] ?? "")?.[1];
  const tag = m?.[2]?.toLowerCase();
  const by = tag === "model" || (!tag && band && !alarm) ? "model" : tag === "threshold" || alarm ? "alarm" : null;
  const clause = reading && by === "model" && band ? `${reading} g, above its normal band of under ${band} g (model)`
    : reading && by === "alarm" && alarm ? `${reading} g, above the ${alarm} g alarm level` : m?.[1];
  const detail = `${kindLabel(h.kind)}${drill ? " (DRILL)" : ""}${clause ? ", " + clause : ""}`;
  const run = SENSOR_ID.exec(String(h.event_id));
  return { text: `${RISK_WORDS[f.risk] || words(f.risk)} - ${detail}`, detail, by, alarm: alarm ?? null, drill,
    runId: run ? run[1] : null, eventId: h.event_id, at: h.occurred_at };
}

// Facility detail: opened by a click on a marker (or a card's "Sensor reading" button) for a facility with a live sensor
// anomaly, so an Elevated bridge without a dispatch card still shows why it is flagged and the reading against the
// normal band, and a High bridge keeps its pinned card with the reading beside it. The panel sits above the
// cards in the side panel, so a card pin never moves it. Any other facility keeps its tooltip only, and clicking one
// closes the panel rather than pushing the cards down for nothing.
let selectedFacility = null, detailSeq = 0, detailSig = null, detailOpener = null;
function selectFacility(fid) {
  const f = lookup.facilities.get(fid);
  if (!f || !sensorReason(f)) { closeFacilityDetail(false); return; }
  if (selectedFacility !== fid) detailOpener = document.activeElement;
  selectedFacility = fid; detailSig = null;
  drawFacilityDetail(true);
}
// Focus returns to where it was (the map when that element is gone), so Esc or Close never strands a keyboard user.
function closeFacilityDetail(refocus = true) {
  const had = selectedFacility != null;
  selectedFacility = null; detailSig = null; detailSeq++;
  $("facility-detail").hidden = true;
  if (had && refocus) { const back = detailOpener?.isConnected ? detailOpener : map.getContainer(); back.focus?.({ preventScroll: true }); }
  detailOpener = null;
}
const SVG = "http://www.w3.org/2000/svg";
function svg(tag, attrs, text) {
  const n = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs || {})) n.setAttribute(k, v);
  if (text != null) n.textContent = text;
  return n;
}
const hms = (t) => new Date(t).toISOString().slice(11, 19);
// Rows arrive newest first; the line runs oldest to newest. Colours come from CSS classes so light and dark both work,
// and an anomalous reading is also a larger square, never colour alone. The x axis is UTC; the first flagged reading
// carries its time. The fixed alarm level is not drawn (the panel says so), because a 0.20 g line would flatten the
// model case, whose readings stay under 0.15 g.
function sensorChart(rows) {
  const pts = rows.slice().reverse().filter((r) => r.accel_g != null);
  const W = 340, H = 140, L = 34, R = 6, T = 16, B = 26;
  const top = Math.max(0.01, ...pts.map((r) => Math.max(r.accel_g, r.upper_bound ?? 0))) * 1.1;
  const x = (i) => L + (pts.length < 2 ? (W - L - R) / 2 : (i * (W - L - R)) / (pts.length - 1));
  const y = (v) => T + (1 - v / top) * (H - T - B);
  const flagged = pts.map((r, i) => [i, r]).filter(([, r]) => r.by_ml || r.by_rule);
  const first = flagged[0];
  const span = pts.length ? `${hms(ms(pts[0].ts))} to ${hms(ms(pts.at(-1).ts))} UTC` : "";
  const g = svg("svg", { viewBox: `0 0 ${W} ${H}`, class: "sensor-chart", role: "img",
    "aria-label": `Sensor reading in g against the model's normal band, ${pts.length} readings, ${span}. ` +
      (first ? `${flagged.length} flagged, the first ${first[1].accel_g.toFixed(2)} g at ${hms(ms(first[1].ts))} UTC.` : "None flagged.") });
  g.append(svg("line", { x1: L, y1: y(0), x2: W - R, y2: y(0), class: "axis" }),
    svg("text", { x: L - 3, y: y(0) + 3, class: "tick", "text-anchor": "end" }, "0 g"),
    svg("text", { x: L - 3, y: y(top) + 8, class: "tick", "text-anchor": "end" }, top.toFixed(2) + " g"));
  if (pts.length) {
    const ticks = pts.length < 2 ? [[0, "middle"]] : [[0, "start"], [Math.floor((pts.length - 1) / 2), "middle"], [pts.length - 1, "end"]];
    for (const [i, anchor] of ticks)
      g.append(svg("text", { x: x(i), y: y(0) + 12, class: "tick", "text-anchor": anchor },
        hms(ms(pts[i].ts)) + (i === ticks.at(-1)[0] ? " UTC" : "")));
  }
  const banded = pts.map((r, i) => [i, r]).filter(([, r]) => r.upper_bound != null);
  if (banded.length) {
    const edge = banded.map(([i, r]) => `${x(i)},${y(r.upper_bound)}`);
    g.append(svg("polygon", { class: "band", points: `${x(banded[0][0])},${y(0)} ${edge.join(" ")} ${x(banded.at(-1)[0])},${y(0)}` }),
      svg("polyline", { class: "bound", points: edge.join(" ") }));
  }
  g.append(svg("polyline", { class: "reading", points: pts.map((r, i) => `${x(i)},${y(r.accel_g)}`).join(" ") }));
  // A line needs two points; a lone first reading would otherwise draw nothing.
  if (pts.length === 1) g.append(svg("circle", { class: "reading-dot", cx: x(0), cy: y(pts[0].accel_g), r: 2.5 }));
  for (const [i, r] of flagged) g.append(svg("rect", { class: "flag", x: x(i) - 4, y: y(r.accel_g) - 4, width: 8, height: 8 }));
  if (first) {
    const [i, r] = first;
    g.append(svg("text", { x: x(i), y: Math.max(y(r.accel_g) - 8, 9), class: "flag-label",
      "text-anchor": x(i) > W / 2 ? "end" : "start" }, `flagged ${hms(ms(r.ts))} UTC`));
  }
  return g;
}
async function drawFacilityDetail(takeFocus = false) {
  const box = $("facility-detail"), f = lookup.facilities.get(selectedFacility), why = f && sensorReason(f);
  if (!why) { if (selectedFacility != null) closeFacilityDetail(false); else box.hidden = true; return; } // the anomaly cleared
  const seq = ++detailSeq;
  let rows = [];
  try { rows = await get(`/api/sensors?facility_id=${encodeURIComponent(f.facility_id)}${why.runId ? "&run_id=" + encodeURIComponent(why.runId) : ""}`); }
  catch (e) { /* secondary: the reason still shows without a chart */ }
  if (seq !== detailSeq) return; // a newer selection, close or poll owns the box
  // The 5 s poll refetches, but a rebuild would drop focus from the Close button and reset the operator's reading place.
  const sig = JSON.stringify([f.facility_id, f.risk, why.text, why.by, rows.length, rows[0]?.ts, rows[0]?.accel_g]);
  if (sig === detailSig && !box.hidden) return;
  detailSig = sig;
  const close = el("button", "Close", "pin-btn"); close.type = "button"; close.onclick = () => closeFacilityDetail();
  const head = el("h2"); head.append(`${f.name} `, ...drillTag(f));
  const body = [head, el("p", `${FACILITY_TYPES[f.type] || f.type} \u00b7 risk ${RISK_WORDS[f.risk] || words(f.risk)}`, "by")];
  body.push(el("p", why.text, "sensor-reason"));
  body.push(el("p", "Simulated bridge sensor (SIMULATED). Peak reading every 5 seconds, UTC. g is acceleration as a fraction of gravity; " +
    "model is Flink\u2019s learned band for this bridge.", "by"));
  if (why.by) body.push(el("p", why.by === "model" ? "Flagged by the model\u2019s normal band" : "Flagged by the fixed alarm level", "by"));
  if (rows.length) {
    body.push(sensorChart(rows));
    const key = el("p", null, "by sensor-key");
    key.append(el("span", "Reading", "k-reading"), " ", el("span", "Normal band", "k-bound"), " ", el("span", "Flagged reading", "k-flag"));
    body.push(key);
    if (!rows.some((r) => r.by_ml || r.by_rule) && why.at)
      body.push(el("p", `Flagged reading at ${hms(ms(why.at))} UTC is older than this chart.`, "by"));
    body.push(el("p", "The normal band adapts as the model learns, so it rises after a spike. " +
      `The fixed alarm level${why.alarm ? ` (${why.alarm} g)` : ""} is not drawn.`, "by"));
  } else body.push(el("p", "No scored readings for this run yet.", "by"));
  body.push(close);
  box.replaceChildren(...body);
  box.hidden = false;
  // The aside scrolls (and on a phone the page does), and a pinned card may have left the panel above or below the
  // view, so opening it brings it into view; a poll redraw (takeFocus false) never moves the reading place.
  if (takeFocus) {
    box.focus({ preventScroll: true });
    box.scrollIntoView({ block: "start", behavior: reducedMotion() ? "auto" : "smooth" });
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
    // The drill writes its own "DRILL: " headlines; prefix only the ones that lack it.
    const label = h.headline || h.kind;
    circle.bindTooltip(simulated && !label.startsWith("DRILL") ? `DRILL: ${label}` : label);
    circle.addTo(layers.hazards);
    // On the ring's north edge, not its centre, where it would sit on top of the facility markers it exposes.
    if (simulated) L.marker([h.lat + km / 111.32, h.lon], { interactive: false,
      icon: L.divIcon({ className: "", iconSize: [0, 0], html: '<span class="drill-label">DRILL</span>' }) }).addTo(layers.hazards);
  }
}

// A route line per crew buries the map in long crossing dashes, so only the card under the pointer (or pinned by a
// click on the card or its marker) draws lines. Most cards are still awaiting a decision and have no assigned crew, so
// the facility is always ringed and each crew on offer gets a line of its own style; a card must never look inert.
const focus = { hover: null, pinned: null, card: null }; // pinned: facility id (map), card: card key (which card is lit)
let focusRing = null, ringFor = null;
// card key -> open, set only by the operator's own click on a "Re-planned" summary; without one the history follows the
// pin. Kept across the 5 s redraw, which rebuilds every card.
const historyOpen = new Map();
const offeredAt = new Map(); // facility_id -> crew_ids with an open offer there, rebuilt with the cards
// Pins by card, not facility: a facility can have a card per event, and only the one clicked is lit. The map fit and
// the lines are per facility. Called by a card, its button, a marker or Esc; never by hover or a poll.
function setPinned(fid, key = null) {
  if (fid && zoneFocus) { zoneFocus = null; markZoneFocus(); }
  focus.pinned = fid;
  focus.card = fid ? key : null;
  for (const c of document.querySelectorAll("#dispatches .card[data-facility]")) {
    const on = !!focus.card && c.dataset.card === focus.card;
    c.classList.toggle("pinned", on);
    c.querySelector(".pin-btn")?.setAttribute("aria-pressed", String(on));
    const h = c.querySelector("details.history");
    if (h && !historyOpen.has(c.dataset.card)) h.open = on;
  }
  if (fid) fitFocus(fid);
}
// Once per pin action, never from a poll: a refit on refresh would fight the operator's own panning, and hover must
// not move the map. Unpinning leaves the view where it is. The map element is already only the area beside the side
// panel, so no extra padding for it; the larger bottom padding keeps the Legend control from covering a point.
// maxZoom stops a facility with a single crew nearby from filling the screen.
function fitFocus(fid) {
  const f = lookup.facilities.get(fid);
  if (!f) return;
  const points = [[f.lat, f.lon]];
  for (const [id, e] of crewMarkers) if (e.fid === fid || offeredAt.get(fid)?.includes(id)) points.push(e.marker.getLatLng());
  fitPoints(points);
}
function fitPoints(points) {
  map.fitBounds(L.latLngBounds(points), { paddingTopLeft: [60, 60], paddingBottomRight: [60, 90], maxZoom: 14,
    animate: !reducedMotion() });
}
// Zone focus: one zone's High facilities fitted on the map and its dispatch cards outlined. Exclusive with a card pin
// (the pin owns the map view and the route lines), so each clears the other. Fitted once per press, never by a poll.
let zoneFocus = null;
const zoneHigh = (code) => [...lookup.facilities.values()].filter((f) => f.nws_zone === code && f.risk === "HIGH");
function markZoneFocus() {
  for (const c of document.querySelectorAll("#dispatches .card[data-facility]"))
    c.classList.toggle("zone-lit", !!zoneFocus && lookup.facilities.get(c.dataset.facility)?.nws_zone === zoneFocus);
  for (const b of document.querySelectorAll("#zones .zone-btn")) {
    const on = b.dataset.zone === zoneFocus;
    b.setAttribute("aria-pressed", String(on));
    b.closest(".briefing")?.classList.toggle("focused", on);
  }
}
function setZoneFocus(code) {
  if (code === zoneFocus) return;
  if (code) setPinned(null);
  zoneFocus = code;
  markZoneFocus();
  if (!code) return;
  const high = zoneHigh(code);
  if (high.length) fitPoints(high.map((f) => [f.lat, f.lon]));
  announce(`Zone ${code} focused: ${high.length} High ${high.length === 1 ? "facility" : "facilities"}`);
}
document.addEventListener("keydown", (e) => {
  if (e.key !== "Escape" || e.defaultPrevented || e.target.closest?.("input, select, textarea")) return;
  if (selectedFacility != null) closeFacilityDetail(); else if (focus.pinned) setPinned(null); else if (zoneFocus) setZoneFocus(null);
});
// A facility without a card keeps its tooltip and nothing else. The card is found in the DOM, not in the data, so
// "has a card" means what the operator can see.
function pinFacility(fid) {
  const card = [...document.querySelectorAll("#dispatches .card[data-facility]")].find((c) => c.dataset.facility === fid);
  if (!card) return;
  setPinned(fid, card.dataset.card);
  card.scrollIntoView({ block: "center" });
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
      const marker = L.marker([here.lat, here.lon], { keyboard: false, icon: L.divIcon({ className: "", html: '<div class="crew-icon"></div>', iconSize: [14, 14] }) });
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
    const s = Math.min((now - e.at) / 1000, EXTRAPOLATE_MAX_S) * replaySpeed;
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

// Zone briefings: the zone facts come from the main poll, the report from pollSitreps(); each redraw uses the last
// copy of the other, so the facts render even when the sitreps never load. Only the contents of #zones are replaced,
// so the <details> keeps the operator's open/closed choice across redraws.
let zoneRows = [], sitrepRows = [], lastSitrepCount = -1;
const num = (n) => (n ?? 0).toLocaleString("en-US");
function drawZones(rows) { zoneRows = rows; drawBriefings(); }
function drawSitreps(rows) {
  sitrepRows = rows; drawBriefings();
  // Count changes only: an updated report with the same count stays silent, as the redraw itself does.
  if (rows.length !== lastSitrepCount) {
    lastSitrepCount = rows.length;
    if (rows.length) announce(`${rows.length} situation ${rows.length === 1 ? "report" : "reports"}`);
  }
}
const TOP_ZONES = 3;
let moreOpen = false;
function zoneTag(z, r) {
  // The live zone decides: a report written while the zone was all drill must not label a zone that has since gone
  // MIXED. With no zone facts yet, the report's own flag is all there is.
  if (z) return z.source === "MIXED" ? [" ", el("span", "REAL + DRILL", "drill-tag")] : drillTag(z);
  return drillTag(r || {});
}
// What the operator still has to do in a zone, from rows the console already holds, in a fixed order; zero items are
// not shown. "Awaiting" is the headline's own count (awaitingGroups), so the two never disagree.
function attentionItems(code, z, shelterZones) {
  const offered = new Set(lastDispatches.map((d) => d.facility_id + ">" + d.event_id));
  const bare = zoneHigh(code).filter((f) => !offered.has(f.facility_id + ">" + f.top_event_id)).length;
  const cards = awaitingGroups.filter((g) => lookup.facilities.get(g.facility_id)?.nws_zone === code).length;
  const over = shelterZones.has(code) && z ? (z.people_exposed ?? 0) - (z.shelter_spaces ?? 0) : 0;
  return [[bare, `${num(bare)} High without a recommendation`],
    [cards, `${num(cards)} ${cards === 1 ? "card" : "cards"} awaiting a decision`],
    [over, `${num(over)} more occupants than open shelter spaces`]].filter(([n]) => n > 0).map(([, t]) => t);
}
function briefingCard(code, z, r, shelterZones) {
  const high = z?.facilities_high ?? 0;
  const c = el("div", null, "briefing " + (high > 0 ? "hi" : (z?.facilities_watch ?? 0) > 0 ? "watch" : "") + (zoneFocus === code ? " focused" : ""));
  const head = el("h3");
  const btn = el("button", zoneLabel(code), "zone-btn");
  btn.type = "button";
  btn.dataset.zone = code;
  btn.setAttribute("aria-pressed", String(zoneFocus === code));
  btn.title = "Show this zone's High facilities on the map (Esc to release)";
  btn.onclick = () => setZoneFocus(zoneFocus === code ? null : code);
  head.append(btn, ...zoneTag(z, r));
  const t = r && ms(r.written_at);
  if (r && !isNaN(t)) head.append(el("span", `report as of ${clock(t).slice(0, 5)} UTC`, "meta"));
  c.append(head);
  if (z) {
    const fact = (n, label, cls) => { const s = el("span", null, cls); s.append(el("b", num(n)), ` ${label}`); return s; };
    const row = (...spans) => { const d = el("div"); d.append(...spans); return d; };
    const shelter = shelterZones.has(code) ? fact(z.shelter_spaces, "open shelter spaces") : el("span", "no shelter in zone");
    const now = el("span", "Now:"); now.className = "f-now";
    const f = el("div", null, "facts-line");
    f.append(row(now, fact(z.facilities_high, "High", "f-high"), fact(z.facilities_watch, "Elevated"), fact(z.people_exposed, "occupants")), row(shelter));
    c.append(f);
    const need = attentionItems(code, z, shelterZones);
    if (need.length) c.append(el("p", "Needs attention: " + need.join(" \u00b7 "), "attention"));
  }
  if (r) {
    // The agent writes "Zone WAZnnn: ..." and the card is already headed by the zone; the DRILL prefix stays.
    c.append(el("p", String(r.report || "").replace(/^(DRILL: )?Zone [A-Z]{3}\d+: /, "$1"), "report"));
    if (z && r.facilities_high != null && r.facilities_high !== z.facilities_high)
      c.append(el("p", `Report written at ${num(r.facilities_high)} High; now ${num(z.facilities_high)} High`, "stale"));
  } else {
    c.append(el("p", high > 0 ? "Report pending: written when the zone's High count first reaches 1, 2, 4, 8 or 16" : "No High facilities: no report", "report pending"));
  }
  return c;
}
function drawBriefings() {
  // The redraw rebuilds the buttons, which would drop keyboard focus from the one just pressed.
  const refocus = document.activeElement?.classList?.contains("zone-btn") ? document.activeElement.dataset.zone : null;
  const reports = new Map(sitrepRows.map((r) => [r.nws_zone, r]));
  const facts = new Map(zoneRows.map((z) => [z.nws_zone, z]));
  const shelterZones = new Set([...lookup.facilities.values()].filter((f) => f.type === "SHELTER").map((f) => f.nws_zone));
  const affected = (z) => (z.facilities_high ?? 0) + (z.facilities_watch ?? 0) > 0;
  const shown = [...new Set([...zoneRows.filter(affected).map((z) => z.nws_zone), ...reports.keys()])]
    .sort((x, y) => ((facts.get(y)?.facilities_high ?? 0) - (facts.get(x)?.facilities_high ?? 0)) || cmp(x, y));
  const cards = shown.map((code) => briefingCard(code, facts.get(code), reports.get(code), shelterZones));
  const items = cards.slice(0, TOP_ZONES);
  if (cards.length > TOP_ZONES) {
    const more = el("details", null, "more-zones");
    more.open = moreOpen;
    more.addEventListener("toggle", () => { moreOpen = more.open; });
    more.append(el("summary", `${cards.length - TOP_ZONES} more ${cards.length - TOP_ZONES === 1 ? "zone" : "zones"}`), ...cards.slice(TOP_ZONES));
    items.push(more);
  }
  const quiet = zoneRows.filter((z) => !shown.includes(z.nws_zone)).length;
  if (quiet) items.push(el("div", `${quiet} other ${quiet === 1 ? "zone" : "zones"}: no facilities at risk`, "meta quiet"));
  fillPanel($("zones"), items, "No zone has facilities at risk.");
  if (refocus) [...document.querySelectorAll("#zones .zone-btn")].find((b) => b.dataset.zone === refocus)?.focus({ preventScroll: true });
}
// The fold is an operator preference: remembered across reloads where storage works, and a narrow screen starts closed
// so the cards are not pushed away. Storage can throw (private window, blocked site data), so it is only ever a hint.
(function foldPreference() {
  const d = document.querySelector("#briefings details"), key = "briefings-open";
  let stored = null;
  try { stored = localStorage.getItem(key); } catch (e) { /* render without it */ }
  d.open = stored != null ? stored === "1" : window.innerWidth >= 900;
  d.querySelector("summary").addEventListener("click", () => setTimeout(() => {
    try { localStorage.setItem(key, d.open ? "1" : "0"); } catch (e) { /* not remembered */ }
  }, 0));
})();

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
    // Live options first, withdrawn ones after, so the current plan is what the card opens with.
    g.rows.sort((x, y) => ((x.status === "SUPERSEDED") - (y.status === "SUPERSEDED")) || (x.option_n ?? 0) - (y.option_n ?? 0));
    g.open = g.rows.some((d) => OPEN_STATUSES.includes(d.status));
    g.handled = g.rows.some((d) => d.status !== "SUPERSEDED" && crewWorking(d));
    g.rank = !g.open ? 2 : g.handled ? 1 : 0;
    g.criticality = lookup.facilities.get(g.facility_id)?.criticality ?? 99;
    const lead = g.rows.find((d) => d.option_n === 1 && d.status !== "SUPERSEDED") || g.rows[0];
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

// Survives the 5 s redraw, which rebuilds every card.
const decided = new Map(); // dispatch_id -> action
// dispatch_id -> action as recorded on the decisions topic (own timer, so a reload still shows them). Display only:
// the dispatch rows never change. The in-tab map above answers first, so a click shows at once.
let recorded = new Map(), awaitingGroups = [], dispatchesLoaded = false, lastHeadline = null;
const decisionFor = (id) => decided.get(id) ?? recorded.get(id);
// A group counts as decided when any offer on its card has an ACCEPT or REJECT behind it.
const groupDecision = (g) => {
  const acts = g.rows.filter((d) => d.status === "OFFERED").map((d) => decisionFor(d.dispatch_id)).filter(Boolean);
  return acts.includes("ACCEPT") ? "ACCEPT" : acts[0] || null;
};
function announce(text) { $("announce").textContent = text; }
async function decide(d, action) {
  let r;
  try {
    r = await fetch("/api/decisions", { method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ action, dispatch_id: d.dispatch_id, crew_id: d.crew_id, facility_id: d.facility_id, is_drill: !!d.is_drill }) });
  } catch (e) { r = { ok: false, status: e.message }; }
  if (!r.ok) { const msg = "Decision failed: " + r.status; $("status").textContent = msg; announce(msg); return false; }
  decided.set(d.dispatch_id, action);
  drawDispatches(lastDispatches); redrawHeadline();
  announce(recordedText(d, action));
  // The decision buttons were replaced by the result line; put focus on the card's pin button, not on the page top.
  document.getElementById("dispatch-" + d.dispatch_id)?.closest(".card")?.querySelector(".pin-btn")?.focus({ preventScroll: true });
  return true;
}
const shelterName = (id) => lookup.shelters.get(id)?.name || id;
const shelterFull = (id) => lookup.shelters.get(id)?.available_spaces === 0;
const optionLabel = (n) => n === 1 ? "Recommended crew" : n === 2 ? "Alternate crew" : "Option " + n;
const chip = (text, cls) => el("span", text, "chip " + cls);
// ctx: crew_id -> open cards offering it; taken: crews accepted on some card in this browser.
// cardShelter: the shelter every live option shares, shown once on the card; an option repeats only a different one.
function optionRow(d, shown, ctx, cardShelter) {
  const superseded = d.status === "SUPERSEDED";
  const row = el("div", null, superseded ? "option superseded" : "option");
  row.id = "dispatch-" + d.dispatch_id;
  const shelter = d.shelter_id && d.shelter_id !== cardShelter ? `, shelter: ${shelterName(d.shelter_id)}` : "";
  const crew = lookup.crews.get(d.crew_id);
  // Two columns, label and body, so wrapped crew text lines up under itself. The struck part is its own span so the
  // "Replaced by" link beside it is not struck through. The trailing space keeps innerText reading "label crew".
  const body = el("span", null, "option-body");
  const main = el("span", `${CREW_TYPES[crew?.type] || "Crew"} ${d.crew_id}, ${d.eta_min} min away${shelter}`, "option-main");
  const notes = el("span", null, "option-notes");
  body.append(main, notes);
  row.append(el("span", superseded ? "Withdrawn" : optionLabel(d.option_n), "opt-label"), " ", body);
  const add = (...n) => notes.append(" ", ...n);
  if (!["OFFERED", "SUPERSEDED"].includes(d.status)) add(el("span", words(d.status), "status-" + String(d.status).toLowerCase()));
  if (!superseded && crewWorking(d)) add(chip("Crew " + words(crew.status), "working"));
  if (!superseded && shelter && shelterFull(d.shelter_id)) add(chip("shelter full", "warn"));
  if (d.status === "OFFERED" && !crewWorking(d)) {
    const others = (ctx.offered.get(d.crew_id) || []).filter((g) => g !== d.facility_id);
    if (ctx.taken.get(d.crew_id) && ctx.taken.get(d.crew_id) !== d.facility_id) add(chip("crew taken", "warn"));
    else if (others.length) {
      const note = chip("Same crew also recommended at: " + shortName(others[0]) + (others.length > 1 ? ` +${others.length - 1}` : ""), "note offered");
      note.title = "Same crew also recommended at: " + others.map(facilityName).join(", ");
      add(note);
    }
  }
  if (superseded && d.superseded_by) {
    // The replacement can be missing from this poll (not yet in Lightning, or past the 200-row window): no dead link.
    const next = shown.get(d.superseded_by);
    let ref = el("span", "Replacement not shown", "replaced-by");
    if (next) {
      ref = el("a", `Replaced by crew ${next.crew_id} (re-plan)`, "replaced-by");
      ref.href = "#dispatch-" + encodeURIComponent(d.superseded_by);
      ref.onclick = (e) => { e.preventDefault(); document.getElementById("dispatch-" + d.superseded_by)?.scrollIntoView({ block: "nearest" }); };
    }
    add(ref);
  }
  return row;
}
// A card that needs no decision collapses to its name, tags and this line (the rest is hidden by CSS, shown when the
// card is pinned): every live option's crew is already working the facility or accepted on another card, or nothing
// is open. A decision recorded here does not collapse the card, so the result line stays under the pointer.
function settledLine(g, ctx) {
  const live = g.rows.filter((d) => d.status !== "SUPERSEDED");
  const line = (text) => el("div", text, "status-line");
  if (!g.open) return line(live.length ? "No open recommendation" : "All options withdrawn");
  const working = live.find((d) => crewWorking(d));
  if (working) {
    const crew = lookup.crews.get(working.crew_id);
    return line(`Crew ${words(crew.status)}: ${CREW_TYPES[crew.type] || "Crew"} ${working.crew_id}`);
  }
  const taken = (d) => ctx.taken.get(d.crew_id) && ctx.taken.get(d.crew_id) !== d.facility_id;
  const offered = live.filter((d) => d.status === "OFFERED");
  if (offered.length && offered.every(taken)) return line("Crew taken: every offered crew was accepted on another card");
  return null;
}
// One control line per card: the options share a reason and the operator picks one crew, so a line per option doubles the card.
// One phrase, so a screen reader reads it as one sentence. The claim is "recorded": the decision is written to the
// decisions topic (under --fake, a local file) and read back for the card's status.
function recordedText(d, action) {
  const what = action === "ACCEPT" ? `accept ${optionLabel(d.option_n).toLowerCase()}` : "reject the recommendation";
  const notes = [...(d.is_drill ? ["DRILL"] : []), ...(isFake ? ["offline replay"] : []), "not sent to crews"];
  return `Recorded${isFake ? " locally" : ""} (${notes.join(", ")}): ${what}`;
}
function decisionLine(g, ctx) {
  const offered = g.rows.filter((d) => d.status === "OFFERED");
  if (!offered.length || g.handled) return null;
  const tag = offered.some((d) => d.is_drill) ? " (DRILL)" : "";
  const box = el("div", null, "decide");
  const sent = offered.filter((d) => decided.has(d.dispatch_id));
  if (sent.length) {
    box.append(el("span", recordedText(sent[0], decided.get(sent[0].dispatch_id)), "sent"));
    return box;
  }
  const done = groupDecision(g);
  if (done) {
    box.append(el("span", (done === "ACCEPT" ? "Accepted" : "Rejected") + tag, "sent decided"));
    return box;
  }
  box.append(el("div", "Record decision" + tag + ":", "decide-label"));
  const btns = el("div", null, "decide-btns");
  // Reject goes against the lead (lowest-numbered) offer; the POST payload is per dispatch key either way.
  // All of the card's buttons lock while the request is in flight, so a double click cannot record twice.
  const act = (d, action, text, disabled) => {
    const b = el("button", text, action === "ACCEPT" && d.option_n === Math.min(...offered.map((o) => o.option_n)) ? "primary" : null);
    b.type = "button";
    b.disabled = !!disabled;
    b.onclick = async () => {
      const all = [...btns.querySelectorAll("button")], was = all.map((x) => x.disabled);
      all.forEach((x) => { x.disabled = true; });
      if (!(await decide(d, action))) all.forEach((x, i) => { x.disabled = was[i]; });
    };
    btns.append(b);
  };
  for (const d of offered) {
    const t = ctx.taken.get(d.crew_id);
    act(d, "ACCEPT", d.option_n === 1 ? "Accept recommended" : d.option_n === 2 ? "Accept alternate" : "Accept " + d.option_n, t && t !== d.facility_id);
  }
  act(offered[0], "REJECT", "Reject");
  box.append(btns);
  return box;
}
let lastDispatches = [], awaitingCards = 0, lastCountMsg = "", isFake = false, replaySpeed = 1;
function drawDispatches(rows) {
  lastDispatches = rows;
  const shown = new Map(rows.map((d) => [d.dispatch_id, d]));
  const groups = groupDispatches(rows);
  const ctx = { offered: new Map(), taken: new Map() };
  const byId = new Map(rows.map((d) => [d.dispatch_id, d]));
  for (const g of groups) if (g.rank === 0) for (const d of g.rows) if (d.status === "OFFERED") {
    if (!ctx.offered.has(d.crew_id)) ctx.offered.set(d.crew_id, []);
    ctx.offered.get(d.crew_id).push(d.facility_id);
  }
  for (const id of new Set([...recorded.keys(), ...decided.keys()])) if (decisionFor(id) === "ACCEPT" && byId.has(id)) ctx.taken.set(byId.get(id).crew_id, byId.get(id).facility_id);
  offeredAt.clear();
  for (const g of groups) for (const d of g.rows) if (d.status === "OFFERED" && !crewWorking(d)) {
    if (!offeredAt.has(d.facility_id)) offeredAt.set(d.facility_id, []);
    offeredAt.get(d.facility_id).push(d.crew_id);
  }
  // A pinned card that left the data (past the 200-row window) leaves nothing to light, so release the pin.
  if (focus.card && !groups.some((g) => g.key === focus.card)) setPinned(null);
  // The redraw replaces every card, which would drop keyboard focus from the pin button the operator just used.
  const active = document.activeElement;
  const refocusSel = active?.classList?.contains("pin-btn") ? ".pin-btn" : active?.matches?.("details.history > summary") ? "details.history > summary" : null;
  const refocus = refocusSel ? active.closest(".card")?.dataset.card : null;
  const events = new Set(groups.map((g) => g.event_id));
  fillPanel($("dispatches"), groups.map((g) => {
    const f = lookup.facilities.get(g.facility_id);
    const lit = focus.card === g.key;
    // prio-N draws the priority stripe; the chip still says the word, so colour is never the only carrier.
    const status = settledLine(g, ctx);
    const c = el("div", null, "card" + (f ? " prio-" + f.criticality : "") + (g.open ? "" : " superseded") + (status ? " settled" : "") + (lit ? " pinned" : "") + (zoneFocus && f?.nws_zone === zoneFocus ? " zone-lit" : ""));
    c.id = "card-" + g.key;
    c.dataset.facility = g.facility_id;
    c.dataset.card = g.key;
    c.onmouseenter = () => { focus.hover = g.facility_id; };
    c.onmouseleave = () => { focus.hover = null; };
    const toggle = () => (focus.card === g.key ? setPinned(null) : setPinned(g.facility_id, g.key));
    // The card body is a mouse convenience; keyboard and screen-reader users get the button in the header. Clicks
    // on the decision buttons and the pin button are their own.
    c.onclick = (e) => { if (e.target.tagName !== "BUTTON" && e.target.tagName !== "A" && !e.target.closest("summary")) toggle(); };
    const pin = el("button", "Show on map", "pin-btn");
    pin.type = "button";
    pin.setAttribute("aria-pressed", String(lit));
    pin.setAttribute("aria-label", "Show on map: " + (f?.name || g.facility_id)); // constant, so aria-pressed carries the state
    pin.onclick = toggle;
    // The reply carries one reason for both options, so it is shown once, from the best live option.
    const lead = g.rows.find((d) => d.status !== "SUPERSEDED") || g.rows[0];
    const hazard = lookup.hazards.get(g.event_id);
    // Two rows: the name and the one control that is always there, then the tags and head count. The name leads because it is what
    // the operator scans for; DRILL leads the tag row, so it is still the first thing on every card's left edge.
    const head = el("div", null, "card-head");
    const top = el("div", null, "card-top");
    top.append(el("b", f?.name || g.facility_id, "card-title"), pin);
    // The marker click is mouse only; this is the keyboard and screen-reader route to the reading for a bridge whose
    // card is about the quake. The label names the facility because every card has one.
    if (f && sensorReason(f)) {
      const reading = el("button", "Sensor reading", "pin-btn sensor-btn");
      reading.type = "button";
      reading.setAttribute("aria-label", "Sensor reading: " + f.name);
      reading.onclick = () => selectFacility(g.facility_id);
      top.append(reading);
    }
    const tags = el("div", null, "card-tags");
    tags.append(...(g.rows.some((d) => d.is_drill) ? [el("span", "DRILL", "drill-tag")] : []),
      ...(f ? [chip("Priority: " + (PRIORITY_WORDS[f.criticality] || f.criticality), "crit")] : []),
      ...(events.size > 1 ? [chip(hazard?.magnitude != null ? `M${hazard.magnitude} ${kindLabel(hazard.kind)}` : eventLabel(g.event_id), "event")] : []),
      // Type and head count wrap as one unit, so a line break never splits "Clinic" from its people.
      ...(f ? [el("span", null, "facts")] : []).map((x) => (x.append(chip(FACILITY_TYPES[f.type] || f.type, "type"),
        ...(f.occupancy ? [" \u00b7 ", el("span", `${f.occupancy.toLocaleString("en-US")} people`, "meta")] : [])), x)),
      ...(g.rows.some((d) => d.status === "SUPERSEDED") ? [chip("Re-planned", "note")] : []),
      el("span", "Pinned \u00b7 Esc to unpin", "pin-cue"));
    head.append(top, tags);
    const live = g.rows.filter((d) => d.status !== "SUPERSEDED");
    const shared = live.length && live.every((d) => d.shelter_id && d.shelter_id === live[0].shelter_id) ? live[0].shelter_id : null;
    const options = el("div", null, "options");
    options.append(...live.map((d) => optionRow(d, shown, ctx, shared)));
    const facts = live.length ? [options] : [];
    // Withdrawn options are history: one click away, open while the card is pinned, the operator's choice remembered.
    const gone = g.rows.filter((d) => d.status === "SUPERSEDED");
    let history = null;
    if (gone.length) {
      history = el("details", null, "history");
      history.open = historyOpen.has(g.key) ? historyOpen.get(g.key) : lit;
      const sum = el("summary", `Re-planned: ${gone.length} earlier option${gone.length > 1 ? "s" : ""} withdrawn`);
      sum.onclick = () => historyOpen.set(g.key, !history.open);
      history.append(sum, ...gone.map((d) => optionRow(d, shown, ctx, shared)));
    }
    if (shared) {
      const s = el("div", null, "shelter-line");
      s.append(el("span", "Occupants to shelter: ", "fact-label"), shelterName(shared),
        ...(shelterFull(shared) ? [" ", chip("shelter full", "warn")] : []));
      facts.push(s);
    }
    // After the options: the reason supports a choice the operator reads first, and is always shown in full because
    // it is the evidence of what the agent weighed.
    const why = el("div", null, "why");
    why.append(el("b", "Agent\u2019s reason: ", "why-label"), readableReason(lead.reason));
    c.append(head, ...(status ? [status] : []), ...facts, why, ...[history, decisionLine(g, ctx)].filter(Boolean));
    return c;
  }), "No agent recommendations yet.");
  if (refocus) [...document.querySelectorAll("#dispatches .card")].find((c) => c.dataset.card === refocus)?.querySelector(refocusSel)?.focus({ preventScroll: true });
  // Announce counts only when they change: the redraw itself must stay silent or every poll would re-read the list.
  awaitingGroups = groups.filter((g) => g.rank === 0 && !groupDecision(g));
  awaitingCards = awaitingGroups.length;
  dispatchesLoaded = true;
  markZoneFocus(); drawBriefings();
  const replanned = groups.filter((g) => g.rows.some((d) => d.status === "SUPERSEDED")).length;
  const msg = `${awaitingCards} recommendations awaiting a decision, ${replanned} re-planned`;
  if (msg !== lastCountMsg) { lastCountMsg = msg; announce(msg); }
}
// Sitreps load on their own timer, never inside poll(): a missing table or failed read must not cost the cards
// their redraw or put "update failed" in the status.
async function pollDecisions() {
  try {
    const rows = await get("/api/decisions");
    const next = new Map(rows.map((r) => [r.dispatch_id, String(r.action).toUpperCase()]));
    if ([...next].join() === [...recorded].join()) return;
    recorded = next;
    if (dispatchesLoaded) { drawDispatches(lastDispatches); redrawHeadline(); }
  } catch (e) { /* display only: keep what is shown, say nothing */ }
}
async function pollSitreps() {
  try { drawSitreps(await get("/api/sitreps")); } catch (e) { /* secondary panel: keep what is shown, say nothing */ }
}

// Flagged by the model only (no fixed-rule hit): the headline ends "(model)". Those lead, because a reading the fixed
// alarm level would have missed is the case the model exists for.
const modelOnly = (h) => /\(model\)\s*$/i.test(h.headline || "");
// Live SENSOR hazards that have a facility on the map: model-only first, then earliest flagged, so "the first one" is stable between polls.
function flaggedSensors() {
  return [...lookup.hazards.values()].filter((h) => h.kind === "SENSOR" && h.severity !== "EXPIRED" && lookup.facilities.has(h.facility_id))
    .sort((a, b) => modelOnly(b) - modelOnly(a) || String(a.occurred_at).localeCompare(String(b.occurred_at)) || a.facility_id.localeCompare(b.facility_id));
}
// A button, so a keyboard user reaches the chart before any card exists. Each press opens the next flagged bridge
// (wrapping), centres the map on it and opens its panel.
let sensorTileNext = 0;
function sensorTile(hazards) {
  const n = hazards.length;
  const t = el("button", null, "kpi sensor-tile");
  t.type = "button"; t.dataset.tile = "sensors";
  t.setAttribute("aria-label", `${n} bridge ${n === 1 ? "sensor" : "sensors"} flagged (SIMULATED). Show the next sensor reading.`);
  t.append(el("b", String(n)), el("span", `bridge ${n === 1 ? "sensor" : "sensors"} flagged (SIMULATED)`));
  t.onclick = () => {
    const h = hazards[sensorTileNext++ % n], f = lookup.facilities.get(h.facility_id);
    map.setView([f.lat, f.lon], Math.max(map.getZoom(), 11), { animate: !reducedMotion() });
    selectFacility(h.facility_id);
  };
  return t;
}

// The headline numbers come from rows the console already fetched, so they never disagree with the panels below.
const redrawHeadline = () => lastHeadline && drawHeadline(...lastHeadline);
function drawHeadline(state, zones, crews, shelters, dispatches) {
  lastHeadline = [state, zones, crews, shelters, dispatches];
  const high = state.filter((f) => f.risk === "HIGH");
  const live = new Set(dispatches.filter((d) => d.status !== "SUPERSEDED").map((d) => d.facility_id));
  const covered = new Set(crews.filter((c) => c.status !== "AVAILABLE").map((c) => c.assigned_facility_id));
  const unassigned = high.filter((f) => !covered.has(f.facility_id));
  // The call to action first and emphasised; the rest is context.
  // Cards, counted by drawDispatches from the dispatches themselves (the hazard rows may be gone after a drill ends);
  // the screen-reader announcement counts the same thing.
  const tiles = [["Awaiting decision (recommendations)", awaitingCards, "kpi todo"],
    ["High-risk facilities", high.length],
    ["People in affected area (est.)", zones.reduce((n, z) => n + (z.people_exposed ?? 0), 0).toLocaleString("en-US")],
    ["No recommendation yet", unassigned.filter((f) => !live.has(f.facility_id)).length],
    ["Crews assigned", `${crews.filter((c) => c.status !== "AVAILABLE").length} of ${crews.length}`],
    ["Shelter spaces free", shelters.reduce((n, x) => n + (x.available_spaces ?? 0), 0).toLocaleString("en-US")]];
  // No "first recommendation after the quake" tile: it needs the time a card was written, and the dispatches table
  // only carries recommended_at, which is when the facility turned HIGH.
  const flaggedBridges = flaggedSensors();
  const kept = document.activeElement?.dataset?.tile;
  $("headline").replaceChildren(...tiles.map(([label, value, cls]) => {
    const t = el("div", null, cls || "kpi");
    t.append(el("b", String(value)), el("span", label));
    return t;
  }), ...(flaggedBridges.length ? [sensorTile(flaggedBridges)] : []));
  if (kept) $("headline").querySelector(`[data-tile="${kept}"]`)?.focus({ preventScroll: true });
}

// A <details> so the operator can fold it: at 1280 px an open legend sits on top of markers.
const legend = L.control({ position: "bottomleft" });
legend.onAdd = () => {
  const d = L.DomUtil.create("details", "legend");
  d.open = window.innerWidth >= 1500;
  d.innerHTML = "<summary>Legend</summary>" +
    '<div><i class="dot ok"></i>Normal (small) <i class="dot watch"></i>Elevated (medium) <i class="dot high"></i>High risk (large)</div>' +
    '<div><i class="sw solid"></i>Real hazard <i class="sw drill"></i>Simulated hazard (DRILL)</div>' +
    '<div><i class="crew-sw"></i>Response crew <i class="route-sw"></i>Route of an assigned crew <i class="offer-sw"></i>Crew on offer (hover a card, or use its Show on map button; Esc to release)</div>' +
    '<div><i class="ring-sw"></i>Shelter (teal ring; bigger ring = more space free, grey = full)</div>' +
    '<div><i class="sensor-sw"></i>Bridge with a flagged sensor reading (SIMULATED; click it or press Enter for the chart)</div>';
  L.DomEvent.disableClickPropagation(d);
  return d;
};
legend.addTo(map);

// Refit only when this set changes (HIGH facilities, hazard rings), so the operator's own panning survives the 5 s
// polls. Shelters are left out: the ones on open cards sit far from the cluster and zoom the map out to the region.
// The ring's box is plain arithmetic: Leaflet's L.circle#getBounds needs the circle on a map and throws without one.
let fitKey = "";
// Only rings centred near the facilities count: the real USGS feed carries quakes from anywhere (a Papua New Guinea
// event zoomed the map out to the Pacific), and each new far-away event would otherwise force a refit.
const NEAR_DEG = 1.5;
function fitMap(state, hazards) {
  const high = state.filter((f) => f.risk === "HIGH");
  const placed = state.filter((f) => f.lat != null && f.lon != null);
  const near = (h) => placed.some((f) => Math.abs(f.lat - h.lat) < NEAR_DEG && Math.abs(f.lon - h.lon) < NEAR_DEG);
  const rings = hazards.filter((h) => h.lat != null && h.lon != null && near(h));
  const key = [high.map((f) => f.facility_id).sort(), rings.map((h) => h.event_id).sort()].join("|");
  if (key === fitKey) return;
  if (!high.length) { fitKey = key; return; }
  const bounds = L.latLngBounds(high.map((f) => [f.lat, f.lon]));
  for (const h of rings) {
    const dLat = ringKm(h) / 111.32, dLon = dLat / Math.cos(h.lat * Math.PI / 180);
    bounds.extend([[h.lat - dLat, h.lon - dLon], [h.lat + dLat, h.lon + dLon]]);
  }
  map.fitBounds(bounds, { padding: [30, 30], maxZoom: 12 });
  fitKey = key; // only after the fit worked, so a failure is retried on the next poll instead of never
}

function newest(...lists) {
  let best = NaN;
  for (const [rows, ...cols] of lists) for (const r of rows) for (const c of cols) { const t = ms(r[c]); if (t > (best || -Infinity)) best = t; }
  return best;
}

async function poll() {
  try {
    const [state, zones, hazards, crews, shelters, dispatches, drill] = await Promise.all(
      ["state", "zones", "hazards", "crews", "shelters", "dispatches", "drill"].map((n) => get("/api/" + n)));
    isFake = !!drill.fake;
    // A replay played at 10x moves the recorded crews 10x as fast between polls, and not at all once it holds.
    replaySpeed = drill.replay ? (drill.replay.ended ? 0 : drill.replay.speed) : 1;
    lookup.crews = new Map(crews.map((c) => [c.crew_id, c]));
    lookup.hazards = new Map(hazards.map((h) => [h.event_id, h]));
    drawFacilities(state); drawZones(zones); drawHazards(hazards); drawShelters(shelters); drawCrews(crews);
    drawDispatches(dispatches); drawHeadline(state, zones, crews, shelters, dispatches); drawFacilityDetail();
    $("drill-banner").hidden = !drill.active;
    $("attribution").hidden = !hazards.some((h) => !h.is_drill && h.source !== "SIMULATED");
    // The newest timestamp in the data, not the browser clock: it shows how stale the once-a-minute Flink commit is.
    const asOf = newest([state, "updated_at"], [zones, "updated_at"], [crews, "as_of"], [shelters, "as_of"], [dispatches, "recommended_at"]);
    // A played-forward replay names the drill minute on show and, once it reaches the end, that it holds there; the
    // "data as of" clock then reads the recorded time, which is what the cards' own timestamps are compared with.
    const replay = drill.replay ? ` \u2014 ${drill.replay.label}${drill.replay.ended ? ", end of recording (holding the last frame)" : ""}` : "";
    $("status").textContent = (drill.fake ? `Offline replay of a recorded drill${replay} \u2014 not live` : "Served live from Lightning Tables") +
      (isNaN(asOf) ? "" : " \u00b7 data as of " + clock(asOf));
    // Last, so a map error cannot keep the banner and attribution above from updating. It does replace the status with
    // "update failed" below, and fitKey stays unset, so the fit is retried (and the error repeated) on the next poll.
    fitMap(state, hazards);
    // Leaflet makes every interactive SVG path a Tab stop; 120+ unnamed stops sit in front of the cards. Mouse
    // clicks and tooltips are unaffected, and the cards' "Show on map" buttons are the keyboard route.
    for (const p of document.querySelectorAll("#map path.leaflet-interactive")) p.setAttribute("tabindex", "-1");
  } catch (e) {
    const msg = "update failed: " + e.message;
    $("status").textContent = msg;
    if ($("announce").textContent !== msg) announce(msg);
  }
}
poll(); pollSitreps(); pollDecisions(); setInterval(poll, POLL_MS); setInterval(pollSitreps, POLL_MS); setInterval(pollDecisions, POLL_MS); requestAnimationFrame(animate);
