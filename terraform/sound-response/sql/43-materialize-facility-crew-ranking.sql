-- The five nearest suitable AVAILABLE crews for every facility, kept current as crews change. One row per
-- facility, keyed `key` = facility_id (a raw-format key column must be named `key`). It is geometry plus crew
-- status, not an event, so it carries no source or is_drill: those arrive with the impacted facility in
-- dispatch_requests (43).
--
-- Why this is a standing table and not computed when a facility turns HIGH: a Top-N over a join emits
-- progressively. Joining one facility to 20 crews produces rows 1, 2, ... in turn, so the first emission has a
-- single candidate and it re-orders whenever a closer crew arrives. Anything that took "the first row" for an
-- impacted facility would send the agent a partial list. Here the progressive updates happen long before any
-- impact, and dispatch_candidates attaches the settled row to each impacted facility with a plain inner join
-- (43-insert-dispatch-candidates).
--
-- ETA = distance / 50 km/h, rounded UP to whole minutes; haversine on R = 6371.0088 km (sql/31, scripts/exposure.py).
-- Ties break on crew key so the order is reproducible. Crews with no coordinates cannot rank and drop out.
-- Suitable crew types by facility type: BRIDGE, SCHOOL -> STRUCTURAL; SUBSTATION, PUMP_STATION, DEPOT -> UTILITY;
-- CLINIC, SHELTER -> MEDICAL or STRUCTURAL (a second `wanted` row). Only AVAILABLE crews count, so a crew sent
-- elsewhere drops out of the list and the row updates.
--
-- candidates is built with CONCAT_WS over fixed rank slots, not LISTAGG, which does not keep order. Keep the text
-- shape 'C-14 STRUCTURAL 22.5km 27min | C-11 ...': it is what dispatch_agent was tested on.
CREATE OR ALTER MATERIALIZED TABLE facility_crew_ranking (
  `key` STRING NOT NULL,
  candidates STRING,
  candidate_count BIGINT NOT NULL,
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
WITH wanted AS (
  SELECT `key` AS facility_id, lat, lon,
    CASE
      WHEN `type` IN ('CLINIC', 'SHELTER') THEN 'MEDICAL'
      WHEN `type` IN ('SUBSTATION', 'PUMP_STATION', 'DEPOT') THEN 'UTILITY'
      ELSE 'STRUCTURAL'
    END AS crew_type
  FROM facilities
  UNION ALL
  SELECT `key` AS facility_id, lat, lon, 'STRUCTURAL' AS crew_type
  FROM facilities
  WHERE `type` IN ('CLINIC', 'SHELTER')
),
paired AS (
  SELECT
    w.facility_id,
    c.`key` AS crew_key,
    c.`type` AS crew_type,
    2 * 6371.0088 * ASIN(SQRT(
      POWER(SIN(RADIANS(c.lat - w.lat) / 2), 2)
      + COS(RADIANS(w.lat)) * COS(RADIANS(c.lat)) * POWER(SIN(RADIANS(c.lon - w.lon) / 2), 2)
    )) AS km
  FROM wanted w
  JOIN crews c ON w.crew_type = c.`type`
  WHERE c.status = 'AVAILABLE'
),
ranked AS (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY facility_id ORDER BY km ASC, crew_key ASC) AS rn
  FROM paired
),
top5 AS (
  SELECT *,
    CONCAT(crew_key, ' ', crew_type, ' ', CAST(ROUND(km, 1) AS STRING), 'km ',
      CAST(CAST(CEIL(km / 50 * 60) AS INT) AS STRING), 'min') AS cand
  FROM ranked
  WHERE rn <= 5
)
SELECT
  facility_id AS `key`,
  CONCAT_WS(' | ',
    MAX(CASE WHEN rn = 1 THEN cand END),
    MAX(CASE WHEN rn = 2 THEN cand END),
    MAX(CASE WHEN rn = 3 THEN cand END),
    MAX(CASE WHEN rn = 4 THEN cand END),
    MAX(CASE WHEN rn = 5 THEN cand END)
  ) AS candidates,
  COUNT(*) AS candidate_count
FROM top5
GROUP BY facility_id;
