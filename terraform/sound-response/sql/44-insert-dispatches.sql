-- Runs dispatch_agent once per staged facility and writes up to two dispatch rows per reply: option 1 and option 2.
--
-- Input: dispatch_requests (43), append-only as AI_RUN_AGENT requires, one row per impacted facility and event with the
-- crew ranking already attached, so each facility goes to the agent once. Rows arrive in the order Flink processes them, so important facilities are NOT put
-- first: a streaming query has no ORDER BY across rows. (criticality is on the row if a later change wants to route it.)
--
-- Parsing happens in two steps, both here (contract: tests/test_dispatch_parse.py, which reads this file):
--   reply_line  = REGEXP_EXTRACT of the whole response with the REPLY_LINE pattern: the last complete line anywhere
--                 in the response (the model writes its reasoning first and that reasoning can mention crews and
--                 DRILL:).
--   every field = REGEXP_EXTRACT of reply_line only, never of the response.
-- Patterns are pasted as their own string literals: Flink SQL does not treat backslash as an escape, so the text
-- between the quotes is the regex. No CONCAT may assemble them: the test can only see whole literals.
--
-- The task's sensor= part appears only on a card a bridge sensor raised (detail, from 31) and is appended as a CASE
-- because CONCAT returns NULL if any argument is NULL. It states the reading; it does not claim the sensor detected or
-- foretold anything, and the agent is asked to quote it, not to confirm it. The wording lives in this task, and the
-- CREATE AGENT prompt (42) repeats it, so a change to either needs the other re-read (and a DROP AGENT for 42).
--
-- Guards (the CASE in WHERE):
--   is_drill = true  -> the line must open with `DRILL:` (a reply the model forgot to label is dropped);
--   is_drill = false -> the word drill must not appear on the line at all (a mislabelled real-event reply is dropped).
-- Dropped replies leave no dispatch row, the failure is visible as a facility with no card, and the agent's own log
-- table (dispatch_agent_log, keyed by request_id = the facility>event key) shows what it said.
-- Option 1 needs a crew and an ETA; option 2 is emitted only when its own crew and ETA parse. NONE means no shelter.
-- A crew id the agent made up is not caught here (no join back to crews); the candidates list makes it unlikely.
--
-- flagged_at is impacted_at carried from impacted_facilities (Kafka time of the exposure that made the facility HIGH).
-- recommended_at is the time this projection runs, i.e. after AI_RUN_AGENT returned: the card's real write time.
-- CURRENT_TIMESTAMP is allowed here and not in 43-insert-impacted-facilities because this query is append-only
-- (append table -> LATERAL AI_RUN_AGENT -> projection); Flink rejects it only in an updating result. It is cast to
-- TIMESTAMP(3) in the session time zone, which this pipeline assumes is UTC (sql/30). If a restart replays the queue,
-- replayed cards get a new recommended_at but keep their flagged_at.
-- The re-plan (47) writes the same keys again with status 'SUPERSEDED' and superseded_by; its request_id and new
-- keys carry '#R1', so they never collide with the ones written here.
INSERT INTO dispatches
WITH fresh AS (
  SELECT `key`, facility_id, event_id, `type`, lat, lon, criticality, occupancy, source, is_drill, impacted_at,
    candidates, detail
  FROM dispatch_requests
),
asked AS (
  SELECT f.`key`, f.facility_id, f.event_id, f.criticality, f.source, f.is_drill, f.impacted_at,
    r.agent_status, r.response
  FROM fresh AS f,
  LATERAL TABLE(AI_RUN_AGENT(
    'dispatch_agent',
    CONCAT(
      'facility_id=', f.facility_id,
      '; type=', COALESCE(f.`type`, 'UNKNOWN'),
      '; criticality=', COALESCE(CAST(f.criticality AS STRING), 'UNKNOWN'),
      '; occupancy=', COALESCE(CAST(f.occupancy AS STRING), '0'),
      '; lat=', CAST(f.lat AS STRING),
      '; lon=', CAST(f.lon AS STRING),
      '; event_id=', f.event_id,
      '; is_drill=', CASE WHEN f.is_drill THEN 'true' ELSE 'false' END,
      '; candidates=', COALESCE(f.candidates, ''),
      CASE WHEN f.detail IS NOT NULL
        THEN CONCAT('; sensor=', f.detail, '. WHY is one short sentence for a recommended post-earthquake inspection of this bridge: quote the reading in g against the normal band for that bridge, or against the 0.20 g alarm level when the fixed rule fired')
        ELSE ''
      END,
      '; shelters_query=SELECT * FROM `shelter_inventory` ORDER BY as_of DESC LIMIT 60'
    ),
    f.`key`,
    'dispatch_agent_log'
  )) AS r(agent_status, response)
),
lined AS (
  SELECT `key`, facility_id, event_id, source, is_drill, impacted_at,
    REGEXP_EXTRACT(response, '(?s).*(?:^|\n)([^\r\n]*O1_CREW=C-[0-9]+[^\r\n]*WHY=[^\r\n]*)', 1) AS reply_line
  FROM asked
),
parsed AS (
  SELECT `key`, facility_id, event_id, source, is_drill, impacted_at,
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
  SELECT *
  FROM parsed
  WHERE crew_1 IS NOT NULL
    AND eta_1 IS NOT NULL
    AND CASE WHEN is_drill THEN drill_prefix IS NOT NULL ELSE drill_mention IS NULL END
),
-- One reply becomes two rows by unnesting the option numbers, not by a UNION ALL of two SELECTs over `kept`: Flink
-- planned each UNION branch as its own copy of the AI_RUN_AGENT call (measured: two agent runs per facility, with
-- option 1 and option 2 taken from different replies), which doubles the model cost and can offer one crew twice.
options AS (
  SELECT k.*, o.option_n
  FROM kept AS k
  CROSS JOIN UNNEST(ARRAY[1, 2]) AS o(option_n)
)
SELECT
  COALESCE(facility_id, '') || '>' || COALESCE(event_id, '') || '-O' || CAST(option_n AS STRING) AS `key`,
  facility_id, event_id, option_n,
  CASE WHEN option_n = 1 THEN crew_1 ELSE crew_2 END AS crew_id,
  CASE WHEN option_n = 1 THEN eta_1 ELSE eta_2 END AS eta_min,
  CASE WHEN option_n = 1 THEN shelter_1 ELSE shelter_2 END AS shelter_id,
  reason,
  'OFFERED' AS status, is_drill, source, impacted_at AS flagged_at,
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS recommended_at, CAST(NULL AS STRING) AS superseded_by
FROM options
WHERE option_n = 1 OR (crew_2 IS NOT NULL AND eta_2 IS NOT NULL);
