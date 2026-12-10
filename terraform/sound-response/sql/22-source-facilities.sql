-- Fictional facilities the seed step writes; Flink joins them to hazards for exposure and risk, and
-- the console and agents read them through Lightning. Lightning keeps every version of an upsert row,
-- so readers order by as_of and take the newest row per facility. The key is the facility_id.
CREATE TABLE IF NOT EXISTS facilities (
  `key` STRING NOT NULL,
  `name` STRING,
  `type` STRING,
  lat DOUBLE,
  lon DOUBLE,
  nws_zone STRING,
  county STRING,
  criticality INT,
  occupancy INT,
  is_fictional BOOLEAN,
  as_of TIMESTAMP(3),
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
