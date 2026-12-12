-- Operator accept/reject decisions the console writes, an append-only audit trail served through Lightning.
-- No Flink statement reads it. The key is the dispatch_id.
CREATE TABLE IF NOT EXISTS decisions (
  `key` STRING NOT NULL,
  decided_at TIMESTAMP(3),
  `action` STRING,
  crew_id STRING,
  facility_id STRING,
  is_drill BOOLEAN NOT NULL
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
