-- One current situation report per NWS zone, written by sitrep_agent (49). Key = the zone code, so Lightning keeps
-- one report per zone; readers still order by written_at DESC and keep the first row per key, because
-- /query/v1alpha1 may return every version.
--
-- report begins with 'DRILL: ' exactly when is_drill (49 adds the prefix after checking the agent wrote it).
-- The counts are the facts the report was written from. open_cards is always NULL: see 48-agent-sitrep.
-- written_at is when 49 processed the reply. source and is_drill follow zone_impact (DRILL invariant).
CREATE TABLE IF NOT EXISTS sitreps (
  `key` STRING NOT NULL,
  nws_zone STRING,
  report STRING,
  facilities_high INT,
  people_exposed INT,
  shelter_spaces INT,
  open_cards INT,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  written_at TIMESTAMP(3),
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
