-- Fictional response crews: the generator seeds them and the dispatch flow updates status and
-- assignment. Readers (agents, console) take the newest as_of row per crew because Lightning keeps
-- every version. assigned_facility_id is null while unassigned. The key is the crew_id.
CREATE TABLE IF NOT EXISTS crews (
  `key` STRING NOT NULL,
  `type` STRING,
  status STRING,
  lat DOUBLE,
  lon DOUBLE,
  home_base STRING,
  assigned_facility_id STRING,
  as_of TIMESTAMP(3),
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
