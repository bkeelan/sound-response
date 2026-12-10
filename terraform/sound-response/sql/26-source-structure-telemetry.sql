-- Bridge sensor windows (peak acceleration and tilt over 5 s) from the generator; Flink's anomaly
-- detection reads them to raise bridge_anomalies. Bridges only. The key is the facility_id.
CREATE TABLE IF NOT EXISTS structure_telemetry (
  `key` STRING NOT NULL,
  ts TIMESTAMP(3),
  accel_g DOUBLE,
  tilt_mrad DOUBLE
) DISTRIBUTED BY (`key`) INTO 4 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
