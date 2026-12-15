-- Re-plans a stale card: runs dispatch_agent once per replan_requests row and, from that one reply, writes up to four
-- dispatch rows: the new options (OFFERED, keys <card>#R1-O1 / -O2) and the old options' new versions (SUPERSEDED, the
-- old keys <card>-O1 / -O2, superseded_by = the replacing key, every other column kept as 44 wrote it).
--
-- Same agent and same reply format as 44, so the parse below is 44's, literal for literal (contract:
-- tests/test_dispatch_parse.py; tests/test_replan_sql.py checks this file against it). The task is 44's task with the
-- stale reason and the full shelter in front; the agent's prompt already excludes shelters with no space, and the
-- explicit "do not choose" covers a Lightning read up to a minute older than the fill.
--
-- One reply becomes up to four rows by UNNEST of slot numbers, never by UNION ALL: Flink plans each UNION branch as its
-- own AI_RUN_AGENT call (measured on 44). Slots: 1, 2 = new options; 3, 4 = old options 1, 2.
-- An old option 2 is superseded by the new option 2 when the reply has one, else by the new option 1.
-- A reply that does not parse or fails the DRILL guard writes nothing: the old card stays OFFERED, and
-- dispatch_agent_log (request_id = the '#R1' key) shows what the agent said.
--
-- recommended_at is the time this projection runs (see 44): for the new options, when the re-plan reply was
-- processed; for the SUPERSEDED versions, when they were superseded, so each sorts above its own OFFERED version under
-- ORDER BY recommended_at DESC. flagged_at is the facility's original HIGH time on all four.
INSERT INTO dispatches
WITH fresh AS (
  SELECT `key`, stale_key, facility_id, event_id, full_shelter_id, stale_reason, `type`, lat, lon, criticality,
    occupancy, candidates, source, is_drill, flagged_at, old_reason,
    o1_crew_id, o1_eta_min, o1_shelter_id, o2_crew_id, o2_eta_min, o2_shelter_id
  FROM replan_requests
),
asked AS (
  SELECT f.`key`, f.stale_key, f.facility_id, f.event_id, f.source, f.is_drill, f.flagged_at, f.old_reason,
    f.o1_crew_id, f.o1_eta_min, f.o1_shelter_id, f.o2_crew_id, f.o2_eta_min, f.o2_shelter_id,
    r.agent_status, r.response
  FROM fresh AS f,
  LATERAL TABLE(AI_RUN_AGENT(
    'dispatch_agent',
    CONCAT(
      'RE-PLAN: ', COALESCE(f.stale_reason, 'Shelter ' || f.full_shelter_id || ' is full'),
      '. Earlier recommendations for this facility named that shelter. Recommend again exactly as for a new facility, but do not',
      ' recommend shelter ', f.full_shelter_id, ' or any shelter with available_spaces 0. ',
      'If the earlier WHY quotes a sensor reading (earlier WHY: ', COALESCE(f.old_reason, 'none'), '), WHY again describes a',
      ' recommended post-earthquake inspection and quotes that reading in g against the normal band for that bridge, or',
      ' against the 0.20 g alarm level when the fixed rule fired. ',
      'facility_id=', f.facility_id,
      '; type=', COALESCE(f.`type`, 'UNKNOWN'),
      '; criticality=', COALESCE(CAST(f.criticality AS STRING), 'UNKNOWN'),
      '; occupancy=', COALESCE(CAST(f.occupancy AS STRING), '0'),
      '; lat=', CAST(f.lat AS STRING),
      '; lon=', CAST(f.lon AS STRING),
      '; event_id=', f.event_id,
      '; is_drill=', CASE WHEN f.is_drill THEN 'true' ELSE 'false' END,
      '; candidates=', COALESCE(f.candidates, ''),
      '; shelters_query=SELECT * FROM `shelter_inventory` ORDER BY as_of DESC LIMIT 60'
    ),
    f.`key`,
    'dispatch_agent_log'
  )) AS r(agent_status, response)
),
lined AS (
  SELECT `key`, stale_key, facility_id, event_id, source, is_drill, flagged_at, old_reason,
    o1_crew_id, o1_eta_min, o1_shelter_id, o2_crew_id, o2_eta_min, o2_shelter_id,
    REGEXP_EXTRACT(response, '(?s).*(?:^|\n)([^\r\n]*O1_CREW=C-[0-9]+[^\r\n]*WHY=[^\r\n]*)', 1) AS reply_line
  FROM asked
),
parsed AS (
  SELECT `key`, stale_key, facility_id, event_id, source, is_drill, flagged_at, old_reason,
    o1_crew_id, o1_eta_min, o1_shelter_id, o2_crew_id, o2_eta_min, o2_shelter_id,
    REGEXP_EXTRACT(reply_line, '^[\s*`>_-]*(DRILL):[\s*`_]*O1_CREW=', 1) AS drill_prefix,
    REGEXP_EXTRACT(reply_line, '([Dd][Rr][Ii][Ll][Ll])', 1) AS drill_mention,
    REGEXP_EXTRACT(reply_line, 'O1_CREW=(C-[0-9]+)', 1) AS crew_1,
    TRY_CAST(REGEXP_EXTRACT(reply_line, 'O1_ETA_MIN=([0-9]{1,4});', 1) AS INT) AS eta_1,
    NULLIF(REGEXP_EXTRACT(reply_line, 'O1_SHELTER=(S-[0-9]+|NONE)', 1), 'NONE') AS shelter_1,
    REGEXP_EXTRACT(reply_line, 'O2_CREW=(C-[0-9]+)', 1) AS crew_2,
    TRY_CAST(REGEXP_EXTRACT(reply_line, 'O2_ETA_MIN=([0-9]{1,4});', 1) AS INT) AS eta_2,
    NULLIF(REGEXP_EXTRACT(reply_line, 'O2_SHELTER=(S-[0-9]+|NONE)', 1), 'NONE') AS shelter_2,
    TRIM(REGEXP_EXTRACT(reply_line, 'WHY=([^\r\n]*)', 1)) AS reason
  FROM lined
  WHERE reply_line IS NOT NULL
),
kept AS (
  SELECT *, crew_2 IS NOT NULL AND eta_2 IS NOT NULL AS has_2
  FROM parsed
  WHERE crew_1 IS NOT NULL
    AND eta_1 IS NOT NULL
    AND CASE WHEN is_drill THEN drill_prefix IS NOT NULL ELSE drill_mention IS NULL END
),
slots AS (
  SELECT k.*, s.slot, CASE WHEN s.slot <= 2 THEN s.slot ELSE s.slot - 2 END AS option_n
  FROM kept AS k
  CROSS JOIN UNNEST(ARRAY[1, 2, 3, 4]) AS s(slot)
)
SELECT
  CASE WHEN slot <= 2 THEN `key` ELSE stale_key END || '-O' || CAST(option_n AS STRING) AS `key`,
  facility_id, event_id, option_n,
  CASE slot WHEN 1 THEN crew_1 WHEN 2 THEN crew_2 WHEN 3 THEN o1_crew_id ELSE o2_crew_id END AS crew_id,
  CASE slot WHEN 1 THEN eta_1 WHEN 2 THEN eta_2 WHEN 3 THEN o1_eta_min ELSE o2_eta_min END AS eta_min,
  CASE slot WHEN 1 THEN shelter_1 WHEN 2 THEN shelter_2 WHEN 3 THEN o1_shelter_id ELSE o2_shelter_id END AS shelter_id,
  CASE WHEN slot <= 2 THEN reason ELSE old_reason END AS reason,
  CASE WHEN slot <= 2 THEN 'OFFERED' ELSE 'SUPERSEDED' END AS status,
  is_drill, source, flagged_at,
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS recommended_at,
  CASE
    WHEN slot = 3 THEN `key` || '-O1'
    WHEN slot = 4 THEN `key` || CASE WHEN has_2 THEN '-O2' ELSE '-O1' END
    ELSE CAST(NULL AS STRING)
  END AS superseded_by
FROM slots
WHERE slot IN (1, 3) OR (slot = 2 AND has_2) OR (slot = 4 AND o2_crew_id IS NOT NULL);
