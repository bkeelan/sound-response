-- sitrep_agent's work queue: the first version of each sitrep_triggers row, one per zone, source and level.
-- Append-only, because AI_RUN_AGENT (49) needs an append-only input; the agent reads this plain table, the shape
-- dispatch_requests gives 44. source and is_drill follow zone_impact (DRILL invariant).
CREATE TABLE IF NOT EXISTS sitrep_requests (
  `key` STRING NOT NULL,
  nws_zone STRING NOT NULL,
  high_level INT,
  facilities_high INT,
  people_exposed INT,
  shelter_spaces INT,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  triggered_at TIMESTAMP(3)
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
