-- First version of each stale_dispatches key, as an append-only row, so each stale card is re-planned once; the
-- updates a shelter or ranking change causes later are dropped, and so is the delete when the card is superseded.
--
-- Default op mapping plus WHERE op = 'INSERT', for the reason given in 43-insert-dispatch-requests: with only INSERT
-- mapped, TO_CHANGELOG over an upsert table emitted nothing in Confluent Cloud.
-- A stale row that is deleted and comes back before the re-plan lands (the shelter gains a space, then fills again)
-- is a new INSERT and queues the card again under the same '#R1' key; 47 then rewrites the same keys.
INSERT INTO replan_requests
SELECT `key` || '#R1' AS `key`, `key` AS stale_key, facility_id, event_id, full_shelter_id, stale_reason, detected_at,
  `type`, lat, lon, criticality, occupancy, candidates, candidate_count, source, is_drill, flagged_at, old_reason,
  o1_crew_id, o1_eta_min, o1_shelter_id, o2_crew_id, o2_eta_min, o2_shelter_id
FROM TO_CHANGELOG(
  input => TABLE stale_dispatches PARTITION BY `key`
)
WHERE op = 'INSERT';
