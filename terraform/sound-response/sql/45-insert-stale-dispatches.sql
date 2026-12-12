-- A card is stale when its option 1 is still OFFERED and sends people to a shelter with available_spaces = 0.
-- Regular joins of upsert tables only (the shape 43-insert-dispatch-candidates runs); no TO_CHANGELOG here, the
-- first-version filter happens once, downstream, in replan_requests (46).
--
-- Only option 1's shelter is tested: dispatch_agent is told to use the same shelter in both options, and a join on
-- "o1 or o2 names the shelter" is not an equi-join. A card whose option 2 alone names a full shelter is not re-planned.
--
-- Only original cards (key ends '-O1' straight after the event id) are re-planned. A re-plan's own cards carry '#R1'
-- and are excluded, so an agent that picks a full shelter again cannot loop the pipeline through 45 -> 47 -> 45.
--
-- Option 2 is a LEFT join because 44 writes it only when the reply had a second crew. 44 writes both options of a card
-- together, minutes before a shelter normally fills, so option 2 is in the join state when the shelter row matches.
-- facility_crew_ranking is an INNER join, as in dispatch_candidates: a facility with no available crew waits for one
-- rather than sending the agent an empty list (which yields no reply line, and the old card would stay OFFERED).
--
-- detected_at is the shelter version's as_of, not CURRENT_TIMESTAMP, which Flink rejects in an updating result.
INSERT INTO stale_dispatches
SELECT
  COALESCE(o1.facility_id, '') || '>' || COALESCE(o1.event_id, '') AS `key`,
  COALESCE(o1.facility_id, '') AS facility_id,
  COALESCE(o1.event_id, '') AS event_id,
  s.`key` AS full_shelter_id,
  'Shelter ' || s.`key` || ' is full' AS stale_reason,
  s.as_of AS detected_at,
  f.`type`, f.lat, f.lon, f.criticality, f.occupancy,
  r.candidates, r.candidate_count,
  o1.source, o1.is_drill, o1.flagged_at,
  o1.reason AS old_reason,
  o1.crew_id AS o1_crew_id, o1.eta_min AS o1_eta_min, o1.shelter_id AS o1_shelter_id,
  o2.crew_id AS o2_crew_id, o2.eta_min AS o2_eta_min, o2.shelter_id AS o2_shelter_id
FROM dispatches AS o1
JOIN shelter_inventory AS s
ON o1.shelter_id = s.`key`
JOIN facilities AS f
ON o1.facility_id = f.`key`
JOIN facility_crew_ranking AS r
ON o1.facility_id = r.`key`
LEFT JOIN dispatches AS o2
ON o2.`key` = o1.facility_id || '>' || o1.event_id || '-O2' AND o2.status = 'OFFERED'
WHERE o1.option_n = 1
  AND o1.status = 'OFFERED'
  AND o1.`key` = o1.facility_id || '>' || o1.event_id || '-O1'
  AND s.available_spaces = 0;
