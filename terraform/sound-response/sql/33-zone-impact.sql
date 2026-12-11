-- One row per NWS zone that has a facility: how many facilities are HIGH or WATCH, how many people they
-- hold, and what response capacity the zone has. This is the input the sitrep agent reads per zone.
--
-- Zone of a crew and of a shelter. Neither crews nor shelter_inventory carries a zone, so each is joined to
-- the facility that locates it: a crew by home_base to the DEPOT facility, a shelter by name to the SHELTER
-- facility (the drill generator writes home_base as the depot's name and the shelter's name equal to its
-- facility's, not their ids). Names must therefore be unique per type; both joins are equi-joins on facilities.
--
-- crews and shelter_inventory are upsert tables, so Flink sees only each key's current row and retracts the
-- previous version when a new one arrives; a plain SUM / COUNT is therefore the latest state and no
-- ROW_NUMBER dedupe is needed. (Lightning is different: it keeps every version, which is why readers of the
-- served tables order by a version column.)
--
-- DRILL invariant. is_drill is TRUE only when every active (non-OK) facility in the zone is simulated, so a
-- real hazard is never labelled a drill. source summarizes the same fact: SIMULATED, REAL, MIXED, or NONE
-- when the zone has no active facility. The drill_/real_facilities_high split keeps both counts visible.
--
-- Aggregates read facility_state read-uncommitted so a new HIGH does not wait for that table's once-a-minute
-- Flink commit. No sql.state-ttl: every input is a small keyed table that must stay resident.
--
-- updated_at (the Lightning version column) is the newest wall-clock time behind the zone: facility_state's
-- updated_at and the crews' and shelters' Kafka record times ($rowtime; the producers set no timestamp, so
-- it is produce time). Not their as_of, which is the drill clock and runs ahead of wall time at --speed
-- above 1, so an old zone version could outrank a new one. CURRENT_TIMESTAMP is rejected in an updating
-- result (see 32). Each MAX runs over every row in its group, never a filtered subset, so a crew leaving
-- AVAILABLE cannot move the time back. $rowtime is read inside an aggregate over its own table, before any
-- join, the shape 32 uses for facility_exposure.
CREATE OR ALTER MATERIALIZED TABLE zone_impact (
  `key` STRING NOT NULL,
  facilities_high INT,
  facilities_watch INT,
  people_exposed INT,
  crews_available INT,
  shelter_spaces INT,
  drill_facilities_high INT,
  real_facilities_high INT,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  updated_at TIMESTAMP(3),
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
WITH zones AS (
  SELECT nws_zone
  FROM facilities
  WHERE nws_zone IS NOT NULL
  GROUP BY nws_zone
),
impact AS (
  SELECT
    nws_zone,
    CAST(COUNT(*) FILTER (WHERE risk = 'HIGH') AS INT) AS facilities_high,
    CAST(COUNT(*) FILTER (WHERE risk = 'WATCH') AS INT) AS facilities_watch,
    CAST(COALESCE(SUM(occupancy) FILTER (WHERE risk <> 'OK'), 0) AS INT) AS people_exposed,
    CAST(COUNT(*) FILTER (WHERE risk = 'HIGH' AND is_drill) AS INT) AS drill_facilities_high,
    CAST(COUNT(*) FILTER (WHERE risk = 'HIGH' AND NOT is_drill) AS INT) AS real_facilities_high,
    CAST(COUNT(*) FILTER (WHERE risk <> 'OK' AND is_drill) AS INT) AS drill_active,
    CAST(COUNT(*) FILTER (WHERE risk <> 'OK' AND NOT is_drill) AS INT) AS real_active,
    MAX(updated_at) AS changed_at
  FROM facility_state /*+ OPTIONS('kafka.consumer.isolation-level' = 'read-uncommitted') */
  WHERE nws_zone IS NOT NULL
  GROUP BY nws_zone
),
crews_by_base AS (
  SELECT
    home_base,
    COUNT(*) FILTER (WHERE status = 'AVAILABLE') AS available,
    MAX(CAST(`$rowtime` AS TIMESTAMP(3))) AS changed_at
  FROM crews
  GROUP BY home_base
),
shelters_by_name AS (
  SELECT `name`, SUM(available_spaces) AS spaces, MAX(CAST(`$rowtime` AS TIMESTAMP(3))) AS changed_at
  FROM shelter_inventory
  GROUP BY `name`
),
crew_capacity AS (
  SELECT
    d.nws_zone,
    CAST(SUM(c.available) AS INT) AS crews_available,
    MAX(c.changed_at) AS changed_at
  FROM crews_by_base c
  JOIN facilities d ON d.`name` = c.home_base AND d.`type` = 'DEPOT'
  GROUP BY d.nws_zone
),
shelter_capacity AS (
  SELECT f.nws_zone, CAST(SUM(s.spaces) AS INT) AS shelter_spaces, MAX(s.changed_at) AS changed_at
  FROM shelters_by_name s
  JOIN facilities f ON f.`name` = s.`name` AND f.`type` = 'SHELTER'
  GROUP BY f.nws_zone
)
SELECT
  -- zones already drops NULL zones, but Flink still types nws_zone as nullable and the sink key is NOT NULL;
  -- the COALESCE only changes the type.
  COALESCE(z.nws_zone, '') AS `key`,
  COALESCE(i.facilities_high, 0) AS facilities_high,
  COALESCE(i.facilities_watch, 0) AS facilities_watch,
  COALESCE(i.people_exposed, 0) AS people_exposed,
  COALESCE(cc.crews_available, 0) AS crews_available,
  COALESCE(sc.shelter_spaces, 0) AS shelter_spaces,
  COALESCE(i.drill_facilities_high, 0) AS drill_facilities_high,
  COALESCE(i.real_facilities_high, 0) AS real_facilities_high,
  CASE
    WHEN COALESCE(i.drill_active, 0) > 0 AND COALESCE(i.real_active, 0) > 0 THEN 'MIXED'
    WHEN COALESCE(i.drill_active, 0) > 0 THEN 'SIMULATED'
    WHEN COALESCE(i.real_active, 0) > 0 THEN 'REAL'
    ELSE 'NONE'
  END AS source,
  COALESCE(i.drill_active, 0) > 0 AND COALESCE(i.real_active, 0) = 0 AS is_drill,
  GREATEST(
    COALESCE(i.changed_at, CAST('1970-01-01 00:00:00' AS TIMESTAMP(3))),
    COALESCE(cc.changed_at, CAST('1970-01-01 00:00:00' AS TIMESTAMP(3))),
    COALESCE(sc.changed_at, CAST('1970-01-01 00:00:00' AS TIMESTAMP(3)))
  ) AS updated_at
FROM zones z
LEFT JOIN impact i ON z.nws_zone = i.nws_zone
LEFT JOIN crew_capacity cc ON z.nws_zone = cc.nws_zone
LEFT JOIN shelter_capacity sc ON z.nws_zone = sc.nws_zone;
