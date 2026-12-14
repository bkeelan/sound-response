-- First HIGH per facility per event: the work queue for dispatch_agent. Key = facility_id || '>' || event_id.
--
-- Upsert, not the append table docs/data-model.md names: the GROUP BY that finds the first HIGH is an updating
-- query. Downstream (43-insert-dispatch-requests) reads only each key's first row through TO_CHANGELOG,
-- so later updates to a row never trigger a second dispatch.
-- The facility's name/type/position/criticality/occupancy are copied here so the agent's task is built from one row;
-- source and is_drill follow the event (DRILL invariant).
CREATE TABLE IF NOT EXISTS impacted_facilities (
  `key` STRING NOT NULL,
  facility_id STRING NOT NULL,
  event_id STRING NOT NULL,
  `name` STRING,
  `type` STRING,
  lat DOUBLE,
  lon DOUBLE,
  criticality INT,
  occupancy INT,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  impacted_at TIMESTAMP(3),
  detail STRING,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
