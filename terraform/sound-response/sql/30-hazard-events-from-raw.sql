-- Normalizes the two public feeds in hazard_raw into hazard_events, the shape everything downstream reads.
-- The ingest poller is the only writer of hazard_raw, so every row here is real: is_drill is FALSE by
-- construction, and the drill generator bypasses this statement by writing hazard_events directly with
-- source = SIMULATED. Never derive is_drill from the payload.
--
-- One statement, one branch per payload shape, so a feed's field layout changes in exactly one place. The
-- shape is decided by `$.type` (the poller's expiry marker; a GeoJSON feature has type "Feature") and then by
-- source, never by sniffing fields.
--
-- Malformed input must not fail this statement: it is long-running, and one bad feature that throws would
-- stall every hazard after it. JSON_EXISTS answers FALSE on unparseable JSON, JSON_VALUE / JSON_QUERY return
-- NULL on error by default, and TRY_CAST turns a bad number into NULL. A row with no usable id is dropped
-- (hazard_events.key is NOT NULL); a row with a bad field keeps its id and carries NULL for that field.
--
-- Expiry payloads ({"id": ..., "type": "expiry"}) become a row with severity = 'EXPIRED' and kind NULL: the
-- raw payload carries no kind and joining back to find it would add state for nothing, because
-- facility_exposure (31) correlates the EXPIRED row to the event by event_id alone.
--
-- Timestamps assume the session time zone is UTC (the Flink default; sql.local-time-zone). USGS time is epoch
-- milliseconds; NWS times are ISO-8601 with an offset, so the format string carries XXX.
--
-- A row with no zones carries nws_zones NULL, not an empty array: Flink rejects the empty constructor
-- `ARRAY[]` ("Require at least 1 argument"). facility_exposure (31) filters NULL nws_zones out before it
-- UNNESTs them.
INSERT INTO hazard_events
WITH parsed AS (
  SELECT
    JSON_VALUE(payload, '$.id') AS event_id,
    CASE
      WHEN JSON_VALUE(payload, '$.type') = 'expiry' THEN 'EXPIRY'
      WHEN source = 'USGS' THEN 'QUAKE'
      WHEN source = 'NWS' THEN 'WEATHER_ALERT'
    END AS shape,
    payload,
    source,
    fetched_at
  FROM hazard_raw
  WHERE payload IS NOT NULL
    AND JSON_EXISTS(payload, '$.id')
),
quakes AS (
  SELECT
    event_id,
    source,
    fetched_at,
    TRY_CAST(JSON_VALUE(payload, '$.properties.mag') AS DOUBLE) AS magnitude,
    TRY_CAST(JSON_VALUE(payload, '$.properties.time') AS BIGINT) AS time_ms,
    JSON_VALUE(payload, '$.properties.place') AS place,
    TRY_CAST(JSON_VALUE(payload, '$.geometry.coordinates[0]') AS DOUBLE) AS lon,
    TRY_CAST(JSON_VALUE(payload, '$.geometry.coordinates[1]') AS DOUBLE) AS lat,
    TRY_CAST(JSON_VALUE(payload, '$.geometry.coordinates[2]') AS DOUBLE) AS depth_km
  FROM parsed
  WHERE shape = 'QUAKE'
),
alerts AS (
  SELECT
    event_id,
    source,
    fetched_at,
    JSON_VALUE(payload, '$.properties.event') AS event_name,
    JSON_VALUE(payload, '$.properties.headline') AS headline,
    JSON_VALUE(payload, '$.properties.severity') AS severity,
    TO_TIMESTAMP_LTZ(JSON_VALUE(payload, '$.properties.effective'), 'yyyy-MM-dd''T''HH:mm:ssXXX') AS effective_at,
    TO_TIMESTAMP_LTZ(JSON_VALUE(payload, '$.properties.expires'), 'yyyy-MM-dd''T''HH:mm:ssXXX') AS expires_at,
    -- UGC is an array of zone codes; JSON_QUERY ... RETURNING ARRAY<STRING> yields the bare strings.
    JSON_QUERY(payload, 'lax $.properties.geocode.UGC[*]' RETURNING ARRAY<STRING>) AS ugc
  FROM parsed
  WHERE shape = 'WEATHER_ALERT'
)
SELECT
  event_id AS `key`,
  CAST(TO_TIMESTAMP_LTZ(time_ms, 3) AS TIMESTAMP(3)) AS occurred_at,
  CAST('QUAKE' AS STRING) AS kind,
  source,
  FALSE AS is_drill,
  lat,
  lon,
  magnitude,
  depth_km,
  CASE
    WHEN magnitude IS NULL THEN CAST(NULL AS STRING)
    WHEN magnitude >= 6.0 THEN 'Extreme'
    WHEN magnitude >= 5.0 THEN 'Severe'
    WHEN magnitude >= 4.0 THEN 'Moderate'
    ELSE 'Minor'
  END AS severity,
  CAST(NULL AS ARRAY<STRING>) AS nws_zones,
  place AS headline,
  CAST(TO_TIMESTAMP_LTZ(time_ms + 3600000, 3) AS TIMESTAMP(3)) AS expires_at,
  CAST(NULL AS STRING) AS facility_id
FROM quakes
UNION ALL
SELECT
  event_id AS `key`,
  CAST(COALESCE(effective_at, CAST(fetched_at AS TIMESTAMP_LTZ(3))) AS TIMESTAMP(3)) AS occurred_at,
  CAST('WEATHER_ALERT' AS STRING) AS kind,
  source,
  FALSE AS is_drill,
  CAST(NULL AS DOUBLE) AS lat,
  CAST(NULL AS DOUBLE) AS lon,
  CAST(NULL AS DOUBLE) AS magnitude,
  CAST(NULL AS DOUBLE) AS depth_km,
  severity,
  ugc AS nws_zones,
  COALESCE(headline, event_name) AS headline,
  CAST(expires_at AS TIMESTAMP(3)) AS expires_at,
  CAST(NULL AS STRING) AS facility_id
FROM alerts
UNION ALL
SELECT
  event_id AS `key`,
  fetched_at AS occurred_at,
  CAST(NULL AS STRING) AS kind,
  source,
  FALSE AS is_drill,
  CAST(NULL AS DOUBLE) AS lat,
  CAST(NULL AS DOUBLE) AS lon,
  CAST(NULL AS DOUBLE) AS magnitude,
  CAST(NULL AS DOUBLE) AS depth_km,
  CAST('EXPIRED' AS STRING) AS severity,
  CAST(NULL AS ARRAY<STRING>) AS nws_zones,
  CAST(NULL AS STRING) AS headline,
  fetched_at AS expires_at,
  CAST(NULL AS STRING) AS facility_id
FROM parsed
WHERE shape = 'EXPIRY';
