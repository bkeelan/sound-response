-- One row per dispatch option, keyed dispatch_id = facility_id || '>' || event_id || '-O' || option_n (docs/data-model.md).
-- The key column is named `key` like every other upserted table here: Lightning and scripts/console.py read the upsert
-- key as `key`, and scripts/drill.py accepts either that or `dispatch_id`.
--
-- Created (and Lightning-enabled) before 44 starts because `uv run drill --auto-accept` reads this table at startup
-- and falls back to precomputed crews when it cannot.
--
-- Upsert on purpose: a re-plan (47) rewrites the same key with status SUPERSEDED and superseded_by set to the
-- replacing dispatch_id, Operator decisions are only recorded in `decisions`; nothing here changes status on them. Readers order by recommended_at DESC
-- and keep the first row per key, because /query/v1alpha1 may return every version.
--
-- Two times, two meanings:
--   flagged_at     = when the facility turned HIGH (impacted_facilities.impacted_at, Kafka time of the exposure). It
--                    is in the facility_state clock and survives a statement replay unchanged, so it is what tells
--                    one drill run's cards from an earlier run's.
--   recommended_at = when this version of the row was written: the agent's reply was processed (44, 47), or the
--                    re-plan that superseded it ran (47). "quake -> first recommendation" is measured on this one.
--                    A SUPERSEDED version takes the re-plan's time, so it always sorts above its own OFFERED version.
-- source and is_drill follow the facility's event (DRILL invariant); neither may ever be dropped from this table.
CREATE TABLE IF NOT EXISTS dispatches (
  `key` STRING NOT NULL,
  facility_id STRING,
  event_id STRING,
  option_n INT,
  crew_id STRING,
  eta_min INT,
  shelter_id STRING,
  reason STRING,
  status STRING,
  is_drill BOOLEAN NOT NULL,
  source STRING NOT NULL,
  flagged_at TIMESTAMP(3),
  recommended_at TIMESTAMP(3),
  superseded_by STRING,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
