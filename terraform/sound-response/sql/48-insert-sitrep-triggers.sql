-- zone_impact is an upsert table whose counts fall again when a hazard expires, so a plain filter on it would
-- retract a trigger row. TO_CHANGELOG turns each change into an append-only event (same mapping as
-- 43-insert-impacted-facilities), and the GROUP BY then keeps one row per zone, source and level.
-- facilities_high = 0 is never a trigger: every zone starts there, and reporting it would run the agent once per
-- zone at deploy time with nothing to say.
--
-- No event id in the key: zone_impact has none. A second drill on the same deployment reaches the same keys and
-- writes no new report, which matches dispatches (event ids are fixed, so it writes no new cards either).
--
-- The counts are MAX over the group; only the group's first version reaches the agent (48-insert-sitrep-requests),
-- and that version holds the counts of the change that crossed the level. triggered_at is zone_impact.updated_at,
-- not CURRENT_TIMESTAMP, which Flink rejects in an updating result.
INSERT INTO sitrep_triggers
WITH changes AS (
  SELECT
    `key` AS nws_zone,
    CASE
      WHEN facilities_high >= 16 THEN 16
      WHEN facilities_high >= 8 THEN 8
      WHEN facilities_high >= 4 THEN 4
      WHEN facilities_high >= 2 THEN 2
      ELSE 1
    END AS high_level,
    facilities_high, people_exposed, shelter_spaces, source, is_drill, updated_at
  FROM TO_CHANGELOG(
    input => TABLE zone_impact PARTITION BY `key`,
    op_mapping => MAP['INSERT, UPDATE_AFTER', 'UPSERT']
  )
  WHERE facilities_high > 0
)
SELECT
  COALESCE(nws_zone, '') || '>' || COALESCE(source, 'NONE') || '>' || CAST(high_level AS STRING) AS `key`,
  COALESCE(nws_zone, '') AS nws_zone,
  high_level,
  MAX(facilities_high) AS facilities_high,
  MAX(people_exposed) AS people_exposed,
  MAX(shelter_spaces) AS shelter_spaces,
  COALESCE(source, 'NONE') AS source,
  COALESCE(is_drill, FALSE) AS is_drill,
  MIN(updated_at) AS triggered_at
FROM changes
GROUP BY nws_zone, high_level, source, is_drill;
