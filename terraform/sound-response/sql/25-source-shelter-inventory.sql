-- Fictional shelters; the generator writes a new version every 15 s. Lightning keeps every version,
-- so readers order by as_of and take the newest row per shelter. The key is the shelter_id.
CREATE TABLE IF NOT EXISTS shelter_inventory (
  `key` STRING NOT NULL,
  `name` STRING,
  lat DOUBLE,
  lon DOUBLE,
  capacity INT,
  available_spaces INT,
  as_of TIMESTAMP(3),
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
