-- One row per dispatch option, keyed dispatch_id = facility_id || '>' || event_id || '-O' || option_n (docs/data-model.md).
-- The key column is named `key` like every other upserted table here: Lightning and scripts/console.py read the upsert
-- key as `key`, and scripts/drill.py accepts either that or `dispatch_id`.
--
-- Created (and Lightning-enabled) before 44 starts because `uv run drill --auto-accept` reads this table at startup
-- and falls back to precomputed crews when it cannot.
--
-- Upsert on purpose: a re-plan (not built yet) rewrites the same key with status SUPERSEDED and superseded_by set to the
-- replacing dispatch_id, and the operator's decision flips OFFERED to ACCEPTED. Readers order by recommended_at DESC
-- and keep the first row per key, because /query/v1alpha1 may return every version.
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
  recommended_at TIMESTAMP(3),
  superseded_by STRING,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
