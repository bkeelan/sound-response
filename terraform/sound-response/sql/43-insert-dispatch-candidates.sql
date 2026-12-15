-- Attach each impacted facility's current crew ranking. A regular join of two upsert tables: it emits as soon as
-- both sides have the key, and later ranking changes update the same key, which dispatch_requests ignores.
-- Inner, not LEFT: a LEFT join would first emit the facility with empty candidates, and the first version is the one
-- the agent gets.
--
-- The join reads impacted_facilities as an upsert table rather than a TO_CHANGELOG of it, so the first-version
-- filter happens once, downstream, in dispatch_requests.
INSERT INTO dispatch_candidates
SELECT
  i.`key`, i.facility_id, i.event_id, i.`type`, i.lat, i.lon, i.criticality, i.occupancy, i.source, i.is_drill,
  i.impacted_at, r.candidates, r.candidate_count, i.detail
FROM impacted_facilities AS i
JOIN facility_crew_ranking AS r
ON i.facility_id = r.`key`;
