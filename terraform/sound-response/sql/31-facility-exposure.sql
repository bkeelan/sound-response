-- Which facilities each live hazard exposes, and how badly. One row per facility and event, keyed
-- facility_id || '>' || event_id, upserted as the hazard or its end arrives.
--
-- Exposure rule (docs/data-model.md; scripts/exposure.py is the Python reference and a test pins the two
-- constants together):
--   QUAKE          radius_km = 10 ^ (0.5 * magnitude - 1.55); no row outside it, LOW inside it, HIGH inside half.
--   WEATHER_ALERT  a facility whose nws_zone is in nws_zones; HIGH for severity Extreme/Severe, else LOW.
--   SENSOR         the one facility named by the row's facility_id; always LOW, distance NULL. A sensor anomaly alone
--                  makes a facility WATCH (32) and never drafts a card: only a criticality-1 facility turns LOW into
--                  HIGH, so a criticality-1 facility added later would get a card from a sensor alone.
--                  On a LOW/LOW tie with a quake, the sensor event becomes facility_state's top event (32 breaks
--                  ties by event id, and DRILL-SENSOR-... sorts after DRILL-QUAKE-...), so the console explains an
--                  Elevated bridge by its own reading; a HIGH quake still outranks it.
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
    nws_zones,
    facility_id,
    CAST(`$rowtime` AS TIMESTAMP(3)) AS exposed_at,
    expires_at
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
    2 * 6371.0088 * ASIN(SQRT(
      POWER(SIN(RADIANS(f.lat - l.lat) / 2), 2)
      + COS(RADIANS(l.lat)) * COS(RADIANS(f.lat)) * POWER(SIN(RADIANS(f.lon - l.lon) / 2), 2)
    )) AS distance_km
  FROM live l
  CROSS JOIN facilities f
  WHERE l.kind = 'QUAKE'
),
candidates AS (
  SELECT
    event_id, facility_id, kind, source, is_drill, distance_km, exposed_at, expires_at,
    CASE WHEN distance_km < POWER(10, 0.5 * magnitude - 1.55) / 2 THEN 'HIGH' ELSE 'LOW' END AS base_exposure
  FROM quake_distance
  WHERE distance_km < POWER(10, 0.5 * magnitude - 1.55)
  UNION ALL
  SELECT
    l.event_id, f.`key` AS facility_id, l.kind, l.source, l.is_drill,
    CAST(NULL AS DOUBLE) AS distance_km, l.exposed_at, l.expires_at,
    CASE WHEN l.severity IN ('Extreme', 'Severe') THEN 'HIGH' ELSE 'LOW' END AS base_exposure
  FROM alerts l
  CROSS JOIN UNNEST(l.nws_zones) AS z(zone)
  JOIN facilities f ON f.nws_zone = z.zone
  UNION ALL
  SELECT
    event_id, facility_id, kind, source, is_drill,
    CAST(NULL AS DOUBLE) AS distance_km, exposed_at, expires_at,
    CAST('LOW' AS STRING) AS base_exposure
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
  c.expires_at
FROM candidates c
LEFT JOIN ended e ON c.event_id = e.event_id;
