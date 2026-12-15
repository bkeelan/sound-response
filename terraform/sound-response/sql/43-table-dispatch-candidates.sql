-- One row per impacted facility and event with that facility's crew ranking joined on. Upsert, because the insert
-- (43) is a regular join against facility_crew_ranking and updates the row whenever the ranking changes later; the
-- first version is the ranking as it stood when the facility turned HIGH, and only that one reaches the agent
-- (dispatch_requests). source and is_drill follow the event (DRILL invariant).
CREATE TABLE IF NOT EXISTS dispatch_candidates (
  `key` STRING NOT NULL,
  facility_id STRING NOT NULL,
  event_id STRING NOT NULL,
  `type` STRING,
  lat DOUBLE,
  lon DOUBLE,
  criticality INT,
  occupancy INT,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  impacted_at TIMESTAMP(3),
  candidates STRING,
  candidate_count BIGINT,
  detail STRING,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
