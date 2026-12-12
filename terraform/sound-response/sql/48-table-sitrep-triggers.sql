-- First time each NWS zone reaches a level of HIGH facilities: the trigger table for sitrep_agent. Key =
-- zone || '>' || source || '>' || level, e.g. WAZ316>SIMULATED>4.
--
-- Levels, not every count: high_level is 1, 2, 4, 8 or 16 (the zone has at least that many HIGH facilities), so
-- a zone is reported when its first facility turns HIGH and each time the count doubles, at most five reports per
-- zone and source. A report per HIGH facility would repeat the dispatch cards (WAZ316 holds 59 facilities).
-- source is in the key so a zone that turns from SIMULATED to MIXED is reported again with the new label.
--
-- Upsert because the GROUP BY that finds the first row per level is an updating query (the shape of
-- impacted_facilities, 43). Downstream (48-insert-sitrep-requests) reads only each key's first version, so the
-- later updates here never trigger a second report. The counts are the ones the report is written from.
-- source and is_drill follow zone_impact (DRILL invariant).
CREATE TABLE IF NOT EXISTS sitrep_triggers (
  `key` STRING NOT NULL,
  nws_zone STRING NOT NULL,
  high_level INT,
  facilities_high INT,
  people_exposed INT,
  shelter_spaces INT,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  triggered_at TIMESTAMP(3),
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
