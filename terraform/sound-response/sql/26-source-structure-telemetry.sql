-- Bridge sensor windows (peak acceleration and tilt over 5 s) from the generator. Bridges only.
-- The key is the facility_id. source and is_drill are carried like on every event table (DRILL invariant);
-- run_id names the drill run that wrote the row (drill start to the second, UTC) and is the suffix of the
-- sensor event ids the drill ends, so an anomaly statement can tell runs apart. ts is NOT NULL with a
-- watermark so the table can be an event-time input; the 5 s allows for the generator's tick jitter.
CREATE TABLE IF NOT EXISTS structure_telemetry (
  `key` STRING NOT NULL,
  ts TIMESTAMP(3) NOT NULL,
  accel_g DOUBLE,
  tilt_mrad DOUBLE,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  run_id STRING NOT NULL,
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) DISTRIBUTED BY (`key`) INTO 4 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
