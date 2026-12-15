# Sound Response data model

The data contract every component builds against: generators and the ingest poller write these topics; Flink derives the rest; Lightning Tables serve them; agents and the console read them. Change this file first, then the code.

Conventions (inherited from the quickstart): every topic is keyed, `'key.format' = 'raw'`, `'value.format' = 'avro-registry'`; source topics are upsert tables unless marked append; all timestamps are UTC `TIMESTAMP(3)`; names are business-readable, snake_case columns, kebab-case files. Synthetic data only; every facility, crew and shelter is fictional.

## DRILL invariant

Real and simulated events share topics and the pipeline. Two columns make that safe and they are never dropped:

- `source STRING` — `USGS`, `NWS`, `WSDOT`, or `SIMULATED`.
- `is_drill BOOLEAN` — `true` iff `source = 'SIMULATED'`.

Every derived table below carries both, aggregates included (`zone_impact.source` is `SIMULATED`, `REAL`, `MIXED` or `NONE`). Agent tasks carry `is_drill`, and agent replies begin with `DRILL:` when it is true. `tests/test_sql_contract.py` fails any table in the Derived tables list whose `CREATE` lacks either column.

## Source topics

| topic | mode | key | columns |
|---|---|---|---|
| `hazard_raw` | append | `event_id` | `payload STRING` (one GeoJSON feature, verbatim), `source`, `fetched_at` |
| `hazard_events` | append | `event_id` | `occurred_at`, `kind` (`QUAKE`, `WEATHER_ALERT`, `ROAD`, `SENSOR`), `source`, `is_drill`, `lat DOUBLE`, `lon DOUBLE`, `magnitude DOUBLE` (quake), `depth_km DOUBLE`, `severity STRING` (NWS severity or derived), `nws_zones ARRAY<STRING>` (UGC codes, the NWS zone identifiers; NULL when there are none), `headline STRING`, `expires_at`, `facility_id STRING` (set only on a hazard about one facility, `SENSOR`; NULL otherwise) |
| `facilities` | upsert | `facility_id` | `name`, `type` (`SUBSTATION`, `PUMP_STATION`, `DEPOT`, `CLINIC`, `SCHOOL`, `BRIDGE`, `SHELTER`), `lat`, `lon`, `nws_zone` (NWS public-forecast-zone UGC, e.g. `WAZ315` Seattle; verified list in `data/facilities.csv`), `county`, `criticality INT` (1 highest – 3; the console shows 1, 2, 3 as priority Critical, Important, Standard, `PRIORITY_WORDS` in `scripts/static/app.js`), `occupancy INT`, `is_fictional BOOLEAN` (always true), `as_of` |
| `crews` | upsert | `crew_id` | `type` (`STRUCTURAL`, `UTILITY`, `MEDICAL`), `status` (`AVAILABLE`, `EN_ROUTE`, `ON_SITE`), `lat`, `lon`, `home_base`, `assigned_facility_id` (nullable), `as_of` |
| `crew_telemetry` | append | `crew_id` | `ts`, `lat`, `lon`, `speed_kph`, `heading` — every 5 s while `EN_ROUTE` |
| `shelter_inventory` | upsert (versioned) | `shelter_id` | `name`, `lat`, `lon`, `capacity INT`, `available_spaces INT`, `as_of` — a new version every 15 s; readers take the latest `as_of` per shelter |
| `structure_telemetry` | append | `facility_id` | `ts`, `accel_g DOUBLE` (peak acceleration in g over the 5 s window, simulated deck-mounted strong-motion sensor; g is acceleration as a fraction of gravity), `tilt_mrad DOUBLE`, `source`, `is_drill`, `run_id` (the drill run: its start to the second in UTC, e.g. `20260115T180000`) — bridges only (in the drill, F-097 in the quake's outer ring also spikes at T+3:00 to roughly 0.08-0.15 g, under the 0.20 g alarm level that the three inner bridges exceed); `ts` is the event-time column with a 5 s watermark |
| `decisions` | append | `dispatch_id` | `decided_at`, `action` (`ACCEPT`, `REJECT`), `crew_id`, `facility_id`, `is_drill` — written by the console |

The real feeds write only `hazard_raw`; Flink normalizes them into `hazard_events`. The drill generator writes `hazard_events` directly with `source = 'SIMULATED'`. Its event ids end in the run id (`DRILL-QUAKE-1-20260115T180000`), so repeated drills on one deployment do not share rows. Sensor values are simulated and chosen to be plausible; they are not calibrated to any real bridge or ground-motion model, and 0.04 g is not a typical ambient level. A real deployment would also need sensor health checks and calibration, handling of false triggers (heavy trucks, construction, impacts) and handling of lost telemetry; the demo has none. Here a silent sensor leaves the bridge Normal, and a quiet sensor does not mean a sound bridge.

A sensor anomaly is a `SENSOR` hazard with id `DRILL-SENSOR-<run_id>-<facility_id>`; the drill writes its `EXPIRED` row at the end for every bridge it spiked.

Expiry is event-driven, not clock-driven, because Flink evaluates `CURRENT_TIMESTAMP` once per record and never retracts a row that later ages out. Every hazard row carries `expires_at`, and the writer also emits a final row for the same `event_id` with `severity = 'EXPIRED'` when the hazard ends: the drill generator at the scripted time, the poller when an NWS alert leaves the active list or a quake leaves the USGS one-hour window (payload `{"id": "<event_id>", "type": "expiry"}`). Flink turns that row into `exposure = 'NONE'` for the event, which drives `facility_state` back toward `OK`.

## Derived tables (Flink)

| table | mode | key | columns |
|---|---|---|---|
| `facility_exposure` | upsert | `facility_id || '>' || event_id` | `facility_id`, `event_id`, `kind`, `source`, `is_drill`, `distance_km`, `exposure` (`NONE`, `LOW`, `HIGH`), `exposed_at`, `expires_at`, `detail` (the raising sensor's headline on a quake pair a sensor raised to `HIGH`, otherwise NULL) |
| `facility_state` | upsert | `facility_id` | `name`, `type`, `lat`, `lon`, `nws_zone`, `criticality`, `occupancy`, `risk` (`OK`, `WATCH`, `HIGH`; the console shows Normal, Elevated, High), `top_event_id`, `top_kind`, `top_detail` (the top exposure's sensor headline, if any), `source`, `is_drill`, `since`, `updated_at` — a row with no active exposure has `source = 'NONE'`, `is_drill = false` |
| `zone_impact` | upsert | `nws_zone` | `facilities_high`, `facilities_watch`, `people_exposed`, `crews_available`, `shelter_spaces`, `drill_facilities_high`, `real_facilities_high`, `source` (SIMULATED, REAL, MIXED or NONE), `is_drill` (true only when every active exposure in the zone is simulated), `updated_at` |
| `sensor_readings_scored` | append | `facility_id` (Kafka key) | every `structure_telemetry` reading with the model's normal band: `facility_id`, `ts`, `accel_g`, `forecast_value`, `upper_bound` (both NULL while the model warms up), `by_ml` (model anomaly above `upper_bound`), `by_rule` (`accel_g` over the fixed 0.20 g alarm level, illustrative), `source`, `is_drill`, `run_id`. No primary key and not newest-first: readers page one `facility_id` and `run_id`, newest `ts` first, under Lightning's 200-row cap |
| `impacted_facilities` | upsert | `facility_id || '>' || event_id` | first `HIGH` per facility per top event: `facility_id`, `event_id`, `name`, `type`, `lat`, `lon`, `criticality`, `occupancy`, `source`, `is_drill`, `impacted_at` (the `facility_state.updated_at` that first showed `HIGH`), `detail` (the top exposure's `detail`) |
| `dispatch_candidates` | upsert | `facility_id || '>' || event_id` | the impacted facility's columns plus `candidates` (up to five ranked crews as text) and `candidate_count`, from `facility_crew_ranking`, and `detail` carried from `impacted_facilities` |
| `dispatch_requests` | append | `facility_id || '>' || event_id` | first version of each `dispatch_candidates` row, so each facility and event goes to the agent once; it carries `detail` because the sensor reading cannot be joined in later (the agent's input must be append-only), and the agent's task quotes it as `sensor=` only when it is set |
| `dispatches` | upsert | `dispatch_id` (= `facility_id || '>' || event_id || '-O' || n`) | `facility_id`, `event_id`, `option_n INT`, `crew_id`, `eta_min INT`, `shelter_id` (nullable), `reason STRING`, `status` (`OFFERED`, `SUPERSEDED`; `ACCEPTED` is reserved for a decision by EOC staff, which no statement writes yet), `is_drill`, `source`, `flagged_at` (facility turned `HIGH`), `recommended_at` (this version written: agent reply processed, or superseded by a re-plan), `superseded_by` (nullable). A re-plan's options are keyed `facility_id || '>' || event_id || '#R1-O' || n` |
| `stale_dispatches` | upsert | `facility_id || '>' || event_id` (the card) | an `OFFERED` option 1 whose shelter has `available_spaces = 0`: `full_shelter_id`, `stale_reason STRING` (`Shelter S-02 is full`), `detected_at` (shelter `as_of`), `source`, `is_drill`, the facility, its current crew ranking and the old options' columns |
| `replan_requests` | append | `<card>#R1` | first version of each `stale_dispatches` row, with `stale_key` pointing back to the card |
| `sitrep_triggers` | upsert | `nws_zone || '>' || source || '>' || high_level` | first `zone_impact` row per zone, source and level of HIGH facilities (`high_level` 1, 2, 4, 8 or 16: the first HIGH, then each doubling): `nws_zone`, `high_level`, `facilities_high`, `people_exposed`, `shelter_spaces`, `source`, `is_drill`, `triggered_at` (the earliest `zone_impact.updated_at` at that level). Limit: `zone_impact` can jump from 0 to 18 High in one update, and only the highest level that update crosses fires, so a zone is reported once per jump, not once per level |
| `sitrep_requests` | append | same as `sitrep_triggers` | first version of each `sitrep_triggers` row, so each zone level goes to the situation-report agent once: the same columns (`nws_zone`, `high_level`, `facilities_high`, `people_exposed`, `shelter_spaces`, `source`, `is_drill`, `triggered_at`) |
| `sitreps` | upsert | `nws_zone` (stored in the `key` column) | one current report per zone: `nws_zone`, `report STRING` (one or two sentences, begins `DRILL: ` exactly when `is_drill`), `facilities_high`, `people_exposed`, `shelter_spaces` (the counts the report was written from), `open_cards INT` (always NULL: not computed), `source`, `is_drill`, `written_at` (reply processed). Served as a Lightning Table; readers order by `written_at` DESC |

## Supporting tables

These carry no `source` or `is_drill` because they are not events: the ranking is geometry plus crew status, and the drill flag arrives with the impacted facility in `dispatch_candidates`.

| table | mode | key | columns |
|---|---|---|---|
| `facility_crew_ranking` | upsert | `facility_id` | `candidates` (the five nearest suitable `AVAILABLE` crews, nearest first, each with distance and ETA at 50 km/h), `candidate_count` |
| `dispatch_agent_log` | append | none | the `AI_RUN_AGENT` system log of `dispatch_agent` and `sitrep_agent`: one row per iteration with the tool calls and the model's finish reason; its columns are fixed by Confluent |

Crews and shelters have no zone of their own: a crew's `home_base` is its depot's facility name and a shelter's `name` equals its SHELTER facility's name, and `zone_impact` joins on those names. Facility names are unique per type (tested in `tests/test_facilities.py`), so the join is exact.

Readers keep the newest row per key (`NEWEST_FIRST` in `scripts/setup_rtce.py`): `/query/v1` returns only the latest row per key, but the `/query/v1alpha1` fallback can return every version.

## Exposure and risk

Exposure rule (illustrative, not ShakeMap): a quake exposes a facility when `distance_km < 10 ^ (0.5 * magnitude - 1.55)` (M6.1 → ~32 km, M5.4 → ~14 km, M3.0 → ~0.9 km); `HIGH` inside half that radius, `LOW` otherwise, except that a facility inside the radius is `HIGH` when a live `SENSOR` hazard names it (same `is_drill`, `occurred_at` from 1 minute before to 5 minutes after the quake's); the key stays `facility_id>quake_event_id`, and if the sensor expires the exposure falls back to `LOW` while a card already drafted stays.

A `SENSOR` hazard (a flagged bridge reading, `facility_id` set) exposes that one facility, always `LOW` with no distance, so a bridge with only a sensor anomaly is `WATCH` (Elevated) and no card is drafted for it; keep it that way for Critical (priority 1) facilities, where `LOW` would mean `HIGH`. A weather alert exposes every facility whose `nws_zone` is in `nws_zones`, `HIGH` when severity is `Extreme` or `Severe`. Risk: `HIGH` if any `HIGH` exposure, or `LOW` exposure on criticality 1; `WATCH` for other `LOW` exposure; else `OK`. The haversine uses an Earth radius of 6371.0088 km in both `scripts/exposure.py` and the SQL.

High means "recommend an inspection first", not "damaged": there is no damage estimate here, only shaking exposure and, for one bridge, its own sensor. A card recommends a post-earthquake inspection; EOC staff pass the recommendation to the bridge owner's engineers, who inspect and decide on closure.

Raw bridge readings (`structure_telemetry`) do not change risk; only the `SENSOR` hazard derived from them does. `facility_exposure` and the hazard writer read `hazard_events` and the scored readings read-uncommitted so a sensor row is not held for a once-a-minute commit; after a failover that can show a row the writer later aborts.

Limit: a revised quake that shrinks its radius does not retract earlier exposure pairs; only an `EXPIRED` row clears them.

## Drill clock

T0 = `uv run drill --drill` start. Seeded; every beat is a test fixture.

| T+ | event |
|---|---|
| 0 | facilities, crews (20, all `AVAILABLE`), shelters (4) seeded; telemetry begins |
| 3:00 | `QUAKE` M6.1, depth 25 km, epicenter ~12 km SW of Tacoma (`SIMULATED`) — 24 facilities `HIGH` (14 by `HIGH` exposure, 3 of them bridges, 9 Critical (priority 1) facilities with `LOW` exposure, and F-097 raised by its own sensor), 36 `WATCH` (counts from the 2026-12-14 recording) |
| 3:00–5:00 | bridge sensors within the HIGH radius spike (`accel_g` 0.25–0.6) |
| 3:00–5:00 | the outer-ring bridge F-097 (Driftwood Bridge, 26.1 km) reads about 0.08–0.15 g (SIMULATED), above its normal band of under 0.04 g and under the 0.20 g alarm level; the model flags it and its exposure to the quake becomes `HIGH` |
| 10:00 | `QUAKE` M5.4 ~8 km NE of Olympia — 5 facilities get `HIGH` exposure, among them Critical (priority 1) clinic F-080, which was already `HIGH` from its `LOW` exposure to the first quake. So 4 newly `HIGH`: 28 `HIGH`, 37 `WATCH` in all (2026-12-14 recording) |
| 15:30 | shelter S-02 `available_spaces` reaches 0 (the 15 s inventory updates drain it; the test allows up to 16:00) |
| 25:00 | optional `ROAD` closure on a crew's route (`SIMULATED` unless WSDOT shows a real one) |
| 40:00 | expiry rows for both quakes; telemetry returns to baseline; all facilities `OK` |

## Agents

- `dispatch_agent` ([sql/42](../terraform/sound-response/sql/42-agent-dispatch.sql), called from [sql/44](../terraform/sound-response/sql/44-insert-dispatches.sql)): once per `dispatch_requests` row. The task carries the facility, `is_drill` and up to five ranked crews; the agent's one tool is `rtce_context` ([sql/41](../terraform/sound-response/sql/41-tool-rtce.sql)), which reaches Lightning Tables through the Real-Time Context Engine (RTCE) over the Model Context Protocol (MCP); the agent uses its `queryData` call to read live `shelter_inventory`. Reply, one line, prefixed `DRILL: ` when drilling: `O1_CREW=;O1_ETA_MIN=;O1_SHELTER=;O2_CREW=;O2_ETA_MIN=;O2_SHELTER=;WHY=`. The parser contract is `tests/test_dispatch_parse.py`.
- Re-plan ([sql/45](../terraform/sound-response/sql/45-insert-stale-dispatches.sql) to [sql/47](../terraform/sound-response/sql/47-insert-replanned-dispatches.sql)): the same agent and reply format, once per stale card, with the task prefixed by `stale_reason` and the full shelter to avoid, and the facility's current crew ranking. One statement (sql/47) writes the new options `OFFERED` under `<card>#R1-O<n>` and rewrites the old options `SUPERSEDED` with `superseded_by` set to the replacing key. Re-planned cards are not re-planned again, so the loop cannot cycle. Only option 1's shelter is checked; the agent is told to use one shelter for both options.
- `sitrep_agent` ([sql/48](../terraform/sound-response/sql/48-agent-sitrep.sql), called from [sql/49](../terraform/sound-response/sql/49-insert-sitreps.sql)): once per `sitrep_requests` row, so a zone is reported when its first facility turns `HIGH` and each time its HIGH count doubles. Same model as `dispatch_agent`, no tools: the task carries the zone code, `is_drill`, `facilities_high`, `people_exposed` and `shelter_spaces`. Reply, one line, prefixed `DRILL: ` when drilling: `SITREP=Zone <zone code>: <one or two sentences>`. sql/49 drops a drill reply without the prefix and a real-event reply that says drill, and stores the text after `SITREP=` in `sitreps.report`, prefixed `DRILL: ` when `is_drill`. The parser contract is `tests/test_sitrep_parse.py`. Runs are logged to `dispatch_agent_log` with the trigger key as `request_id`.

Decisions by EOC staff in the console go to `decisions`, and the console reads them back (`GET /api/decisions`, newest per `dispatch_id`) so a recorded ACCEPT or REJECT leaves "Awaiting decision" and survives a reload; dispatch rows are never changed by it; crews in a drill are moved by `uv run drill --auto-accept`, which follows each facility's newest card.

## Naming note

`name`, `type` and `action` are Flink reserved words, so the SQL writes them as `` `name` ``, `` `type` ``, `` `action` `` and Lightning queries as `"name"`, `"type"`, `"action"` (the same treatment the quickstart gives `key`). Avro field names are unaffected.
