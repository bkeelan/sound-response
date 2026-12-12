-- Dispatch cards whose shelter is full right now: one row per card (facility and event), keyed `key` =
-- facility_id || '>' || event_id, the card key the two option rows share. The re-plan (46, 47) reads its first version.
--
-- Keyed per card, not per option row: the agent re-plans a whole card in one run and the re-plan also rewrites the old
-- option rows as SUPERSEDED, so it needs both options' columns on one row. Pairing per-option rows later with a GROUP BY
-- would emit progressively (option 1 alone first), and the first version is the one the re-plan gets.
--
-- Upsert, because the insert (45) is a regular join: it updates when the shelter or crew ranking changes, and the row is
-- deleted once the card's option 1 is no longer OFFERED (the re-plan marked it SUPERSEDED) or the shelter has room again.
-- The old option columns (o1_*, o2_*, old_reason) are carried only so 47 can write the SUPERSEDED versions intact.
-- source and is_drill follow the card's event (DRILL invariant).
CREATE TABLE IF NOT EXISTS stale_dispatches (
  `key` STRING NOT NULL,
  facility_id STRING NOT NULL,
  event_id STRING NOT NULL,
  full_shelter_id STRING NOT NULL,
  stale_reason STRING,
  detected_at TIMESTAMP(3),
  `type` STRING,
  lat DOUBLE,
  lon DOUBLE,
  criticality INT,
  occupancy INT,
  candidates STRING,
  candidate_count BIGINT,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  flagged_at TIMESTAMP(3),
  old_reason STRING,
  o1_crew_id STRING,
  o1_eta_min INT,
  o1_shelter_id STRING,
  o2_crew_id STRING,
  o2_eta_min INT,
  o2_shelter_id STRING,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
