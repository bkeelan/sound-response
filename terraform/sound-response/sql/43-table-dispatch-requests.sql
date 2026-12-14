-- The agent's work queue: the first version of each dispatch_candidates row, one per impacted facility and event.
-- Append-only, because AI_RUN_AGENT (44) needs an append-only input; the agent reads this plain table, the shape
-- that ran in the spike, rather than a TO_CHANGELOG inside 44.
-- source and is_drill follow the event (DRILL invariant).
CREATE TABLE IF NOT EXISTS dispatch_requests (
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
  detail STRING
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
