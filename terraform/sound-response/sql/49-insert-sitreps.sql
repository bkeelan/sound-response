-- Runs sitrep_agent once per sitrep_requests row and writes the zone's current report into sitreps.
--
-- Parsing mirrors 44, in two steps (contract: tests/test_sitrep_parse.py, which reads this file):
--   reply_line  = REGEXP_EXTRACT of the whole response: the last line holding SITREP= and a zone code, so a
--                 restated format line (SITREP=Zone <zone code>) cannot win.
--   every field = REGEXP_EXTRACT of reply_line only.
-- Patterns are pasted as their own string literals (Flink SQL does not treat backslash as an escape).
--
-- Guards: is_drill = true needs the line to open with DRILL:, is_drill = false drops a line that says drill at all,
-- and an empty report is dropped. A dropped reply leaves the zone without a new report; dispatch_agent_log
-- (request_id = the zone>source>level key) shows what the agent said. The log table is shared with
-- dispatch_agent, as 47 shares it with 44: its schema is fixed by Confluent and the request ids cannot collide.
--
-- The stored report is the text after SITREP=, with 'DRILL: ' put back in front when is_drill, so the column
-- begins with exactly that prefix whatever markdown the model wrapped around it.
-- written_at is CURRENT_TIMESTAMP after AI_RUN_AGENT in an append-only query, allowed as in 44.
INSERT INTO sitreps
WITH fresh AS (
  SELECT `key`, nws_zone, facilities_high, people_exposed, shelter_spaces, source, is_drill
  FROM sitrep_requests
),
asked AS (
  SELECT f.`key`, f.nws_zone, f.facilities_high, f.people_exposed, f.shelter_spaces, f.source, f.is_drill,
    r.agent_status, r.response
  FROM fresh AS f,
  LATERAL TABLE(AI_RUN_AGENT(
    'sitrep_agent',
    CONCAT(
      'zone=', f.nws_zone,
      '; is_drill=', CASE WHEN f.is_drill THEN 'true' ELSE 'false' END,
      '; facilities_high=', COALESCE(CAST(f.facilities_high AS STRING), 'UNKNOWN'),
      '; people_exposed=', COALESCE(CAST(f.people_exposed AS STRING), 'UNKNOWN'),
      '; shelter_spaces=', COALESCE(CAST(f.shelter_spaces AS STRING), 'UNKNOWN')
    ),
    f.`key`,
    'dispatch_agent_log'
  )) AS r(agent_status, response)
),
lined AS (
  SELECT nws_zone, facilities_high, people_exposed, shelter_spaces, source, is_drill,
    REGEXP_EXTRACT(response, '(?s).*(?:^|\n)([^\r\n]*SITREP=[^\r\n]*[A-Z]{2}Z[0-9]{3}[^\r\n]*)', 1) AS reply_line
  FROM asked
),
parsed AS (
  SELECT nws_zone, facilities_high, people_exposed, shelter_spaces, source, is_drill,
    REGEXP_EXTRACT(reply_line, '^[\s*`>_-]*(DRILL):[\s*`_]*SITREP=', 1) AS drill_prefix,
    REGEXP_EXTRACT(reply_line, '([Dd][Rr][Ii][Ll][Ll])', 1) AS drill_mention,
    TRIM(REGEXP_EXTRACT(reply_line, 'SITREP=([^\r\n]*)', 1)) AS report_text
  FROM lined
  WHERE reply_line IS NOT NULL
)
SELECT
  COALESCE(nws_zone, '') AS `key`,
  nws_zone,
  CASE WHEN is_drill THEN CONCAT('DRILL: ', report_text) ELSE report_text END AS report,
  facilities_high, people_exposed, shelter_spaces,
  CAST(NULL AS INT) AS open_cards,
  source, is_drill,
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS written_at
FROM parsed
WHERE report_text <> ''
  AND CASE WHEN is_drill THEN drill_prefix IS NOT NULL ELSE drill_mention IS NULL END;
