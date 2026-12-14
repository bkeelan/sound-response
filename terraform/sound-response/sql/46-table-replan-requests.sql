-- The re-plan work queue: the first version of each stale_dispatches row, one per stale card. Append-only, because
-- AI_RUN_AGENT (47) needs an append-only input, and a plain append table read directly is the shape 44 runs.
--
-- `key` = stale card key || '#R1' (e.g. F-055>DRILL-QUAKE-1-20260115T180000#R1): the agent's request_id and the prefix of the new
-- option keys (F-055>DRILL-QUAKE-1-20260115T180000#R1-O1). '#' never occurs in a facility or event id, so it cannot collide with an
-- original card. stale_key is the original card key, whose '-O1'/'-O2' rows 47 marks SUPERSEDED.
-- A second re-plan of the same card would be keyed '#R2' from the '#R1' card (not built: 45 skips re-planned cards).
-- source and is_drill follow the card's event (DRILL invariant).
CREATE TABLE IF NOT EXISTS replan_requests (
  `key` STRING NOT NULL,
  stale_key STRING NOT NULL,
  facility_id STRING NOT NULL,
  event_id STRING NOT NULL,
  full_shelter_id STRING NOT NULL,
  stale_reason STRING,
  detected_at TIMESTAMP(3),
  `type` STRING,
  lat DOUBLE,
  lon DOUBLE,
  criticality INT,
  occupancy INT,
  candidates STRING,
  candidate_count BIGINT,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  flagged_at TIMESTAMP(3),
  old_reason STRING,
  o1_crew_id STRING,
  o1_eta_min INT,
  o1_shelter_id STRING,
  o2_crew_id STRING,
  o2_eta_min INT,
  o2_shelter_id STRING
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
