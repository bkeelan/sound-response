-- First version of each dispatch_candidates key, as an append-only row, so each facility is queued for the agent once
-- per event; the updates a crew move causes later are dropped.
--
-- Default op mapping plus WHERE op = 'INSERT', not op_mapping => MAP['INSERT', ...]: with only INSERT mapped,
-- TO_CHANGELOG over this upsert table emitted nothing in Confluent Cloud, while the default mapping reports each key's
-- first version as INSERT (measured on dispatch_candidates). Mapping every row kind keeps the step that turns upsert
-- rows into INSERT/UPDATE pairs in the plan.
INSERT INTO dispatch_requests
SELECT `key`, facility_id, event_id, `type`, lat, lon, criticality, occupancy, source, is_drill, impacted_at,
  candidates, candidate_count, detail
FROM TO_CHANGELOG(
  input => TABLE dispatch_candidates PARTITION BY `key`
)
WHERE op = 'INSERT';
