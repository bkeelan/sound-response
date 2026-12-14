-- Which facilities each live hazard exposes, and how badly. One row per facility and event, keyed
-- facility_id || '>' || event_id, upserted as the hazard or its end arrives.
--
-- Exposure rule (docs/data-model.md; scripts/exposure.py is the Python reference and a test pins the two
-- constants together):
--   QUAKE          radius_km = 10 ^ (0.5 * magnitude - 1.55); no row outside it, LOW inside it, HIGH inside half,
--                  and HIGH anywhere inside it for a facility with a live SENSOR hazard near the quake's time (below).
--   WEATHER_ALERT  a facility whose nws_zone is in nws_zones; HIGH for severity Extreme/Severe, else LOW.
--   SENSOR         the one facility named by the row's facility_id; always LOW, distance NULL. A sensor anomaly alone
--                  makes a facility WATCH (32) and never drafts a card: only a criticality-1 facility turns LOW into
--                  HIGH, so a criticality-1 facility added later would get a card from a sensor alone.
--                  On a LOW/LOW tie with a quake, the sensor event becomes facility_state's top event (32 breaks
--                  ties by event id, and DRILL-SENSOR-... sorts after DRILL-QUAKE-...), so the console explains an
--                  Elevated bridge by its own reading; a HIGH quake still outranks it.
--
-- Sensor raise. A bridge inside a quake's radius but outside its half radius (LOW) becomes HIGH when a live SENSOR
-- hazard names it with the same is_drill and an occurred_at from 1 minute before to 5 minutes after the quake's
-- (scripts/exposure.py SENSOR_WINDOW_MIN; a test pins both). Only the quake branch raises, and only after the
-- radius filter: a sensor never exposes a facility the quake does not reach, never raises weather, and a quake with
-- NULL magnitude or position has no pair to raise.
--   Why here and not in 32: the exposure row keeps its key facility_id>quake_event_id, so the impacted facility, the
--   dispatch request and the card all follow the one key, and 32 cannot tell an outer-ring quake LOW from a weather
--   LOW. 43 drafts a card from the first HIGH per facility>top_event_id and never retracts it.
--   Why a regular join and not an interval join: hazard_events has no watermark and `sensed` is updating, so there is
--   no time attribute to bound; the window is an ordinary predicate, which also makes the result independent of
--   which of the two rows arrives first.
--   Why the window and the is_drill equality: a real quake must not be raised by a drill's sensor (or the reverse),
--   nor by a reading from an unrelated earlier or later event. Back-to-back drills reuse the same bridges; they are
--   kept apart by the sensor's EXPIRED row, which the drill writes at its end, and by the window. run_id is not
--   matched, so two drills started within a few minutes of each other on one environment could raise each other.
--   Expiry: the sensor's EXPIRED row removes it from `sensed`, so the pair falls back to LOW, but the card already
--   drafted stays.
--   Fan-out: `sensed` keeps one row per live sensor event and `raised` reduces its matches to one row per
--   (quake, facility) pair with a GROUP BY, so the quake branch joins it on that pair key and cannot emit the key
--   twice however many sensors match (a later drill's sensor on the same bridge, say). Not a per-facility
--   MIN/MAX span of occurred_at: a bridge with sensors before and after the window but none inside would overlap
--   it and be raised wrongly. Not an EXISTS predicate: inside a CASE, Flink's subquery rewrite is less certain.
-- Detail. `detail` is the raising sensor's headline, set only on a quake pair that a sensor raised (the non-HIGH arm);
-- every other row is NULL, a pair inside half the radius included, because the sensor did not make that card. It is
-- carried down to the agent's task (32 -> 43 -> 44) because the reading cannot be fetched at card time: 44's input must
-- be append-only and dispatch_requests keeps only each key's first version, so a later join would freeze a version
-- without it. `raised` takes MIN(headline) to stay one row per pair; when several live sensors match, which headline
-- wins is arbitrary but stable, and any of them is a true reading of that bridge in the window.
-- Distance is haversine on a 6371.0088 km sphere (the same radius as scripts/exposure.py).
--
-- Expiry. An event ends with a later hazard_events row whose severity is 'EXPIRED'. That row carries no
-- geometry (poller expiry payloads and drill expiry rows are bare), so instead of recomputing the original
-- region it is turned into a flag: `ended` holds every event_id that has an EXPIRED row, and every pair of
-- the event is LEFT JOINed to it, flipping exposure to 'NONE' by updating the very same (facility, event)
-- key. Because the pairs stay in join state, a later change to a facility row (an as_of refresh) re-emits
-- NONE rather than resurrecting LOW/HIGH, which a separate "emit NONE for the old region" branch would do.
-- facility_state (32) ignores NONE rows.
--
-- Read-uncommitted. Both hazard_events reads use the hint so a SENSOR row, written by an INSERT that commits once a
-- minute, is not held for that commit (the hint 32 and 33 use). The trade-off: after a failover the statement can
-- read rows the writer later aborts, and an upsert key already written for such a row is not retracted.
--
-- Join types and state. All joins are regular (unbounded) joins, no temporal join or LATERAL SNAPSHOT:
--   live x facilities   CROSS JOIN for quakes (the haversine predicate is not an equi-join, so Flink runs a
--                       nested loop over all facilities per hazard row), equi-join on nws_zone for weather.
--   live x ended        LEFT JOIN on event_id; the ended side is an updating GROUP BY, which Flink handles
--                       by retracting the null-padded pair when the EXPIRED row arrives.
-- State is every hazard row ever seen plus every facility, plus one row per ended event: hundreds of events
-- by roughly a hundred facilities. sql.state-ttl is deliberately NOT set: facilities are written once by the
-- seed and never touched again, so an idle-state TTL would silently evict them from the join and drop their
-- exposure, and it would drop hazard rows that a late EXPIRED row (an NWS alert can last days) must still reach.
--
-- Known limit: a revised hazard row (USGS revising a magnitude) adds exposure for the new region but does
-- not retract pairs that fall outside it; only EXPIRED clears them. The drill never revises.
--
-- Expect the planner to put a sink upsert-materializer in front of the table: the key is a computed
-- concatenation, so Flink cannot prove it is the join's upsert key.
CREATE OR ALTER MATERIALIZED TABLE facility_exposure (
  `key` STRING NOT NULL,
  facility_id STRING,
  event_id STRING,
  kind STRING,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  distance_km DOUBLE,
  exposure STRING,
  exposed_at TIMESTAMP(3),
  expires_at TIMESTAMP(3),
  detail STRING,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'key.format' = 'raw',
  'kafka.cleanup-policy' = 'compact',
  'value.format' = 'avro-registry'
)
START_MODE = FROM_BEGINNING
AS
WITH live AS (
  SELECT
    `key` AS event_id,
    kind,
    source,
    is_drill,
    lat,
    lon,
    magnitude,
    severity,
    headline,
    nws_zones,
    facility_id,
    CAST(`$rowtime` AS TIMESTAMP(3)) AS exposed_at,
    expires_at,
    occurred_at
  FROM hazard_events /*+ OPTIONS('kafka.consumer.isolation-level' = 'read-uncommitted') */
  WHERE COALESCE(severity, '') <> 'EXPIRED'
),
-- Only weather alerts with zones reach UNNEST: hazard_events (30) carries nws_zones NULL for quakes, expiry
-- rows and zone-less alerts, and Flink's docs show UNNEST of an empty array yields no rows but say nothing
-- about a NULL one. Filtering first keeps that case out of this long-running statement entirely.
alerts AS (
  SELECT *
  FROM live
  WHERE kind = 'WEATHER_ALERT' AND nws_zones IS NOT NULL
),
-- A sensor hazard has no geometry; it names its bridge, so it joins facilities on facility_id (an equi-join, unlike
-- the quake's haversine). A row with a NULL or unknown facility_id yields no pair. Its EXPIRED row reaches `ended`
-- like any other, so the exposure ends through the same LEFT JOIN as a quake's.
sensors AS (
  SELECT l.event_id, f.`key` AS facility_id, l.kind, l.source, l.is_drill, l.exposed_at, l.expires_at
  FROM live l
  JOIN facilities f ON f.`key` = l.facility_id
  WHERE l.kind = 'SENSOR' AND l.facility_id IS NOT NULL
),
ended AS (
  SELECT DISTINCT `key` AS event_id
  FROM hazard_events /*+ OPTIONS('kafka.consumer.isolation-level' = 'read-uncommitted') */
  WHERE severity = 'EXPIRED'
),
sensed AS (
  SELECT l.event_id, l.facility_id, l.is_drill, l.occurred_at, l.headline
  FROM live l
  LEFT JOIN ended e ON l.event_id = e.event_id
  WHERE l.kind = 'SENSOR' AND l.facility_id IS NOT NULL AND e.event_id IS NULL
),
quake_distance AS (
  SELECT
    l.event_id,
    f.`key` AS facility_id,
    l.kind,
    l.source,
    l.is_drill,
    l.magnitude,
    l.exposed_at,
    l.expires_at,
    l.occurred_at,
    2 * 6371.0088 * ASIN(SQRT(
      POWER(SIN(RADIANS(f.lat - l.lat) / 2), 2)
      + COS(RADIANS(l.lat)) * COS(RADIANS(f.lat)) * POWER(SIN(RADIANS(f.lon - l.lon) / 2), 2)
    )) AS distance_km
  FROM live l
  CROSS JOIN facilities f
  WHERE l.kind = 'QUAKE'
),
raised AS (
  SELECT q.event_id, q.facility_id, MIN(s.headline) AS detail
  FROM quake_distance q
  JOIN sensed s
    ON s.facility_id = q.facility_id
    AND s.is_drill = q.is_drill
    AND s.occurred_at BETWEEN q.occurred_at - INTERVAL '1' MINUTE AND q.occurred_at + INTERVAL '5' MINUTE
  GROUP BY q.event_id, q.facility_id
),
candidates AS (
  SELECT
    q.event_id, q.facility_id, q.kind, q.source, q.is_drill, q.distance_km, q.exposed_at, q.expires_at,
    CASE
      WHEN q.distance_km < POWER(10, 0.5 * q.magnitude - 1.55) / 2 THEN 'HIGH'
      WHEN r.event_id IS NOT NULL THEN 'HIGH'
      ELSE 'LOW'
    END AS base_exposure,
    CASE WHEN q.distance_km < POWER(10, 0.5 * q.magnitude - 1.55) / 2 THEN CAST(NULL AS STRING) ELSE r.detail END AS detail
  FROM quake_distance q
  LEFT JOIN raised r ON r.event_id = q.event_id AND r.facility_id = q.facility_id
  WHERE q.distance_km < POWER(10, 0.5 * q.magnitude - 1.55)
  UNION ALL
  SELECT
    l.event_id, f.`key` AS facility_id, l.kind, l.source, l.is_drill,
    CAST(NULL AS DOUBLE) AS distance_km, l.exposed_at, l.expires_at,
    CASE WHEN l.severity IN ('Extreme', 'Severe') THEN 'HIGH' ELSE 'LOW' END AS base_exposure,
    CAST(NULL AS STRING) AS detail
  FROM alerts l
  CROSS JOIN UNNEST(l.nws_zones) AS z(zone)
  JOIN facilities f ON f.nws_zone = z.zone
  UNION ALL
  SELECT
    event_id, facility_id, kind, source, is_drill,
    CAST(NULL AS DOUBLE) AS distance_km, exposed_at, expires_at,
    CAST('LOW' AS STRING) AS base_exposure,
    CAST(NULL AS STRING) AS detail
  FROM sensors
)
SELECT
  CONCAT(c.facility_id, '>', c.event_id) AS `key`,
  c.facility_id,
  c.event_id,
  c.kind,
  c.source,
  c.is_drill,
  c.distance_km,
  CASE WHEN e.event_id IS NOT NULL THEN 'NONE' ELSE c.base_exposure END AS exposure,
  c.exposed_at,
  c.expires_at,
  c.detail
FROM candidates c
LEFT JOIN ended e ON c.event_id = e.event_id;
