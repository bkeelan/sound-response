-- Position fixes the generator emits every 5 s while a crew is EN_ROUTE; the console map and the
-- agents' ETA tools read them through Lightning. The key is the crew_id.
CREATE TABLE IF NOT EXISTS crew_telemetry (
  `key` STRING NOT NULL,
  ts TIMESTAMP(3),
  lat DOUBLE,
  lon DOUBLE,
  speed_kph DOUBLE,
  heading DOUBLE
) DISTRIBUTED BY (`key`) INTO 4 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
