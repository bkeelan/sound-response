-- Raw public-feed payloads, one GeoJSON feature per record, verbatim. The ingest poller is the
-- only writer; Flink normalizes it into hazard_events. The key is the event_id.
CREATE TABLE IF NOT EXISTS hazard_raw (
  `key` STRING NOT NULL,
  payload STRING,
  source STRING NOT NULL,
  fetched_at TIMESTAMP(3)
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');
