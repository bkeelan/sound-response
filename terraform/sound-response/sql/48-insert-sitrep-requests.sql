-- First version of each sitrep_triggers key, as an append-only row, so each zone level is reported once; the
-- updates later changes in the zone cause are dropped.
--
-- Default op mapping plus WHERE op = 'INSERT', for the reason given in 43-insert-dispatch-requests: with only INSERT
-- mapped, TO_CHANGELOG over an upsert table emitted nothing in Confluent Cloud.
INSERT INTO sitrep_requests
SELECT `key`, nws_zone, high_level, facilities_high, people_exposed, shelter_spaces, source, is_drill, triggered_at
FROM TO_CHANGELOG(
  input => TABLE sitrep_triggers PARTITION BY `key`
)
WHERE op = 'INSERT';
