-- Normalized hazards: the drill generator writes it directly (source = SIMULATED) and Flink derives
-- the real rows from hazard_raw. source and is_drill are never dropped downstream (DRILL invariant).
-- A final row per event_id with severity = 'EXPIRED' ends a hazard. The key is the event_id.
CREATE TABLE IF NOT EXISTS hazard_events (
  `key` STRING NOT NULL,
  occurred_at TIMESTAMP(3),
  kind STRING,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  lat DOUBLE,
  lon DOUBLE,
  magnitude DOUBLE,
  depth_km DOUBLE,
  severity STRING,
  nws_zones ARRAY<STRING>,
  headline STRING,
  expires_at TIMESTAMP(3)
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
