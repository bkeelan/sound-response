# Sound Response data model

The data contract every component builds against: generators and the ingest poller write these topics; Flink derives the rest; Lightning Tables serve them; agents and the console read them. Change this file first, then the code.

Conventions (inherited from the quickstart): every topic is keyed, `'key.format' = 'raw'`, `'value.format' = 'avro-registry'`; source topics are upsert tables unless marked append; all timestamps are UTC `TIMESTAMP(3)`; names are business-readable, snake_case columns, kebab-case files. Synthetic data only; every facility, crew and shelter is fictional.

## DRILL invariant

Real and simulated events share topics and the pipeline. Two columns make that safe and they are never dropped:

- `source STRING` — `USGS`, `NWS`, `WSDOT`, or `SIMULATED`.
- `is_drill BOOLEAN` — `true` iff `source = 'SIMULATED'`.

Every derived table (`facility_exposure`, `facility_state`, `zone_impact`, the changelog staging tables, `dispatches`, `sitreps`) carries both. Agent task strings carry `drill=true|false`; agent replies and sitrep text begin with `DRILL:` when true. A test fails any `CREATE` in `sql/` that lacks either column.

## Source topics

| topic | mode | key | columns |
|---|---|---|---|
| `hazard_raw` | append | `event_id` | `payload STRING` (one GeoJSON feature, verbatim), `source`, `fetched_at` |
| `hazard_events` | append | `event_id` | `occurred_at`, `kind` (`QUAKE`, `WEATHER_ALERT`, `ROAD`), `source`, `is_drill`, `lat DOUBLE`, `lon DOUBLE`, `magnitude DOUBLE` (quake), `depth_km DOUBLE`, `severity STRING` (NWS severity or derived), `nws_zones ARRAY<STRING>` (UGC codes; NULL when there are none), `headline STRING`, `expires_at` |
| `facilities` | upsert | `facility_id` | `name`, `type` (`SUBSTATION`, `PUMP_STATION`, `DEPOT`, `CLINIC`, `SCHOOL`, `BRIDGE`, `SHELTER`), `lat`, `lon`, `nws_zone` (NWS public-forecast-zone UGC, e.g. `WAZ315` Seattle; verified list in `data/facilities.csv`), `county`, `criticality INT` (1 highest – 3), `occupancy INT`, `is_fictional BOOLEAN` (always true), `as_of` |
| `crews` | upsert | `crew_id` | `type` (`STRUCTURAL`, `UTILITY`, `MEDICAL`), `status` (`AVAILABLE`, `EN_ROUTE`, `ON_SITE`), `lat`, `lon`, `home_base`, `assigned_facility_id` (nullable), `as_of` |
| `crew_telemetry` | append | `crew_id` | `ts`, `lat`, `lon`, `speed_kph`, `heading` — every 5 s while `EN_ROUTE` |
| `shelter_inventory` | upsert (versioned) | `shelter_id` | `name`, `lat`, `lon`, `capacity INT`, `available_spaces INT`, `as_of` — a new version every 15 s; readers take the latest `as_of` per shelter |
| `structure_telemetry` | append | `facility_id` | `ts`, `accel_g DOUBLE` (peak acceleration in g over the 5 s window), `tilt_mrad DOUBLE` — bridges only |
| `decisions` | append | `dispatch_id` | `decided_at`, `action` (`ACCEPT`, `REJECT`), `crew_id`, `facility_id`, `is_drill` — written by the console |

The real feeds write only `hazard_raw`; Flink normalizes them into `hazard_events`. The drill generator writes `hazard_events` directly with `source = 'SIMULATED'`.

Expiry is event-driven, not clock-driven, because Flink evaluates `CURRENT_TIMESTAMP` once per record and never retracts a row that later ages out. Every hazard row carries `expires_at`, and the writer also emits a final row for the same `event_id` with `severity = 'EXPIRED'` when the hazard ends: the drill generator at the scripted time, the poller when an NWS alert leaves the active list or a quake leaves the USGS one-hour window (payload `{"id": "<event_id>", "type": "expiry"}`). Flink turns that row into `exposure = 'NONE'` for the event, which drives `facility_state` back toward `OK`.

## Derived tables (Flink)

| table | mode | key | columns |
|---|---|---|---|
| `facility_exposure` | upsert | `facility_id || '>' || event_id` | `facility_id`, `event_id`, `kind`, `source`, `is_drill`, `distance_km`, `exposure` (`NONE`, `LOW`, `HIGH`), `exposed_at`, `expires_at` |
| `bridge_anomalies` | append | `facility_id` | `ts`, `accel_g`, `is_anomaly BOOLEAN`, `score DOUBLE` (from `ML_DETECT_ANOMALIES`) |
| `facility_state` | upsert | `facility_id` | `name`, `type`, `lat`, `lon`, `nws_zone`, `criticality`, `occupancy`, `risk` (`OK`, `WATCH`, `HIGH`), `top_event_id`, `top_kind`, `source`, `is_drill`, `since` |
| `zone_impact` | upsert | `nws_zone` | `facilities_high`, `facilities_watch`, `people_exposed`, `crews_available`, `shelter_spaces`, `drill_facilities_high`, `real_facilities_high`, `updated_at` |
| `facility_state_changes` | append | `facility_id` | `facility_id`, `risk`, `top_event_id`, `is_drill`, `source` — `TO_CHANGELOG` of `facility_state` |
| `impacted_facilities` | append | `facility_id || '>' || top_event_id` | first `HIGH` per facility per event, `impacted_at` |
| `dispatches` | upsert | `dispatch_id` (= `facility_id || '>' || event_id || '-O' || n`) | `facility_id`, `event_id`, `option_n INT`, `crew_id`, `eta_min INT`, `shelter_id` (nullable), `reason STRING`, `status` (`OFFERED`, `ACCEPTED`, `SUPERSEDED`), `is_drill`, `source`, `flagged_at` (facility turned `HIGH`), `recommended_at` (this version written: agent reply processed, or superseded by a re-plan), `superseded_by` (nullable). A re-plan's options are keyed `facility_id || '>' || event_id || '#R1-O' || n` |
| `stale_dispatches` | upsert | `facility_id || '>' || event_id` (the card) | an `OFFERED` option 1 whose shelter has `available_spaces = 0`: `full_shelter_id`, `stale_reason STRING` (`Shelter S-02 is full`), `detected_at` (shelter `as_of`), `source`, `is_drill`, the facility, its current crew ranking and the old options' columns |
| `sitreps` | upsert | `nws_zone` | `text STRING`, `facilities_high`, `dispatches_open`, `is_drill`, `written_at` |

Exposure rule (illustrative, not ShakeMap): a quake exposes a facility when `distance_km < 10 ^ (0.5 * magnitude - 1.55)` (M6.1 → ~32 km, M5.4 → ~14 km, M3.0 → ~0.9 km); `HIGH` inside half that radius, `LOW` otherwise. A weather alert exposes every facility whose `nws_zone` is in `nws_zones`, `HIGH` when severity is `Extreme` or `Severe`. Risk: `HIGH` if any `HIGH` exposure, or `LOW` exposure on criticality 1, or a bridge anomaly during any active exposure; `WATCH` for other `LOW` exposure or an aftershock-swarm zone; else `OK`.

## Drill clock

T0 = `uv run drill --drill` start. Seeded; every beat is a test fixture.

| T+ | event |
|---|---|
| 0 | facilities, crews (20, all `AVAILABLE`), shelters (4) seeded; telemetry begins |
| 3:00 | `QUAKE` M6.1, depth 25 km, epicenter ~12 km SW of Tacoma (`SIMULATED`) — 23 facilities `HIGH` (14 by `HIGH` exposure, 3 of them bridges, plus 9 criticality-1 facilities with `LOW` exposure), 37 `WATCH` |
| 3:00–5:00 | bridge sensors within the HIGH radius spike (`accel_g` 0.25–0.6) |
| 10:00 | `QUAKE` M5.4 ~8 km NE of Olympia — 5 facilities get `HIGH` exposure, among them criticality-1 clinic F-080, which was already `HIGH` from its `LOW` exposure to the first quake. So 4 newly `HIGH`: 27 `HIGH`, 38 `WATCH` in all |
| 15:30 | shelter S-02 `available_spaces` reaches 0 (the 15 s inventory updates drain it; the test allows up to 16:00) |
| 25:00 | optional `ROAD` closure on a crew's route (`SIMULATED` unless WSDOT shows a real one) |
| 40:00 | expiry rows for both quakes; telemetry returns to baseline; all facilities `OK` |

## Agents

- `dispatch_agent`: per `impacted_facilities` row; tools: RTCE `queryData`; task carries `facility_query`, `crews_query`, `shelters_query`, `nearby_query` (pre-filtered Lightning SQL, ≤ 60 rows each) and `drill=`. Reply: `O1_CREW=;O1_ETA_MIN=;O1_SHELTER=;O2_CREW=;O2_ETA_MIN=;O2_SHELTER=;WHY=` prefixed `DRILL:` when drilling.
- Re-plan: same agent and reply format, once per stale card (first version of each `stale_dispatches` row, queued in the append table `replan_requests`, key `<card>#R1`), task prefixed with `stale_reason` and the full shelter to avoid, with the facility's current crew ranking. One statement (sql/47) writes the new options `OFFERED` under `<card>#R1-O<n>` and rewrites the old options `SUPERSEDED` with `superseded_by` set to the replacing key. Re-planned cards are not re-planned again.
- `sitrep_agent`: per `nws_zone` when `zone_impact` or `dispatches` change (debounced 2 min); reply is one paragraph prefixed `DRILL:` when drilling.

## Amendments from the first SQL pass (2026-12-10)

- `facility_state` and `zone_impact` carry `updated_at`; `/query/v1` returns only the latest row per key, but the `/query/v1alpha1` fallback may return every version, so readers dedupe on it (both are in `setup_rtce.NEWEST_FIRST`).
- `zone_impact` carries `source` (`SIMULATED`, `REAL`, `MIXED`, `NONE`) and `is_drill` (true only when every active exposure in the zone is simulated), so the DRILL invariant holds on aggregates too.
- A `facility_state` row with no active exposure has `source = 'NONE'`, `is_drill = false`.
- Crews and shelters have no zone of their own: a crew's `home_base` is its depot's facility name and a shelter's `name` equals its SHELTER facility's name, and `zone_impact` joins on those names. Facility names are unique per type (tested in `tests/test_facilities.py`), so the join is exact; if that ever changes, switch both to facility ids.
- Earth radius in the haversine is 6371.0088 km in both `scripts/exposure.py` and the SQL.
- A revised quake that shrinks its radius does not retract earlier exposure pairs; only an `EXPIRED` row clears them. Acceptable for the drill, documented as a limit.

## Naming note

`name`, `type` and `action` are Flink reserved words, so the SQL writes them as `` `name` ``, `` `type` ``, `` `action` `` and Lightning queries as `"name"`, `"type"`, `"action"` (the same treatment the quickstart gives `key`). Avro field names are unaffected.
