-- Every bridge sensor reading with the model's expected band beside it, one row per reading, written by sql/29-insert-sensor-readings-scored.
-- Sensors register shaking as it happens; nothing here predicts an earthquake. forecast_value and upper_bound are the
-- model's estimate of a normal reading, not a forecast of the next one.
--
-- Append-only, no primary key, on purpose. The sensor-hazards statement (sql/29-insert-sensor-hazards) runs an OVER
-- aggregation over this table, and Flink's OVER needs an append-only input; an upsert table would make it a retract
-- stream the OVER rejects. The console pages by key (newest rows for one facility_id and run_id, under Lightning's
-- 200-row cap) instead of reading the newest version per key, so this table is not in NEWEST_FIRST.
--
-- ts carries the generator's clock and a watermark of its own: the table is read back as a time attribute, and the
-- default watermark would follow the Kafka record time instead of the reading's time (the drill runs on a controllable
-- clock). source, is_drill and run_id come from the reading (DRILL invariant); run_id keeps two drills on one
-- deployment apart.
-- `key` repeats facility_id because a raw-format Kafka key must be a column named `key` (Confluent rejects
-- 'key.format' = 'raw' on any other name); facility_id stays as the column readers filter on.
CREATE TABLE IF NOT EXISTS sensor_readings_scored (
  `key` STRING NOT NULL,
  facility_id STRING NOT NULL,
  ts TIMESTAMP(3) NOT NULL,
  accel_g DOUBLE,
  forecast_value DOUBLE,
  upper_bound DOUBLE,
  by_ml BOOLEAN,
  by_rule BOOLEAN,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  run_id STRING NOT NULL,
  WATERMARK FOR ts AS ts
) DISTRIBUTED BY (`key`) INTO 4 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
