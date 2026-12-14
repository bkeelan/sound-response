-- Turns the first flagged bridge reading of an episode into a SENSOR hazard row. The row carries facility_id so an
-- exposure branch can join it to its bridge, and it ends like a quake: a severity = 'EXPIRED' row with the same id.
--
-- Honest framing: a bridge sensor registers shaking as it happens; nothing here predicts an earthquake. The headline
-- says "sensor anomaly" and the reading, never "forecast" or "warning".
--
-- A flagged reading is by_ml (the model's upward anomaly) or by_rule (accel_g over 0.2 g), both from
-- sensor_readings_scored. Upward only: once a spike enters the model's training window its bounds widen and the return to
-- normal can fall below lower_bound; a drop in shaking is not a hazard and would raise a second alert per episode.
-- The headline states the alarm level whenever the rule fired, even if the model flagged the same reading, and names the
-- model's bound only for a reading the rule did not flag: a reading the rule caught is never presented as detected by
-- the model, and a reading with no model bound (warm-up) never shows one.
--
-- START rule: a flagged reading with no other flag from the same bridge and run in the previous two minutes. `recent`
-- counts flags in a two-minute RANGE that includes the current row, so recent = 1 on a flagged row means it is alone:
-- no carried state and no LAG. One OVER, one window spec (Flink needs identical windows for every OVER aggregate in a
-- query), over an append-only table, which keeps the result append-only for the append hazard_events sink.
-- A second episode in the same run (flags after two quiet minutes) re-emits the same id; 31 keys exposure by event id
-- and upserts, so the repeat is harmless.
--
-- The id is built from NOT NULL columns of the reading, so a later EXPIRED row for the same bridge and run matches it
-- with no lookup. The drill writes those EXPIRED rows itself at the end of the run (ids DRILL-SENSOR-<run_id>-<facility_id>);
-- this statement never writes one. run_id keeps two drills on one deployment from sharing an id. The prefix follows
-- is_drill instead of being hard-coded, as the DRILL: headline prefix does.
--
-- Reads sensor_readings_scored read-uncommitted so the hazard does not wait for that table's once-a-minute commit
-- (the same hint 32 and 33 use). facility_id is hazard_events' last column: the row carries it so the exposure statement
-- can join the hazard to its bridge; lat, lon, magnitude and depth are NULL because a sensor hazard has no epicentre.
INSERT INTO hazard_events
WITH flagged AS (
  SELECT
    facility_id,
    ts,
    accel_g,
    upper_bound,
    COALESCE(by_rule, FALSE) AS by_rule,
    COALESCE(by_ml, FALSE) OR COALESCE(by_rule, FALSE) AS is_flag,
    source,
    is_drill,
    run_id
  FROM sensor_readings_scored /*+ OPTIONS('kafka.consumer.isolation-level' = 'read-uncommitted') */
),
windowed AS (
  SELECT
    facility_id,
    ts,
    accel_g,
    upper_bound,
    by_rule,
    is_flag,
    source,
    is_drill,
    run_id,
    SUM(CASE WHEN is_flag THEN 1 ELSE 0 END)
      OVER (PARTITION BY facility_id, run_id ORDER BY ts RANGE BETWEEN INTERVAL '2' MINUTE PRECEDING AND CURRENT ROW) AS recent
  FROM flagged
)
SELECT
  COALESCE(CASE WHEN is_drill THEN 'DRILL-SENSOR-' ELSE 'SENSOR-' END || run_id || '-' || facility_id, '') AS `key`,
  ts AS occurred_at,
  CAST('SENSOR' AS STRING) AS kind,
  source,
  is_drill,
  CAST(NULL AS DOUBLE) AS lat,
  CAST(NULL AS DOUBLE) AS lon,
  CAST(NULL AS DOUBLE) AS magnitude,
  CAST(NULL AS DOUBLE) AS depth_km,
  CAST('Moderate' AS STRING) AS severity,
  CAST(NULL AS ARRAY<STRING>) AS nws_zones,
  CONCAT(
    CASE WHEN is_drill THEN 'DRILL: ' ELSE '' END,
    'Bridge sensor anomaly: ',
    CAST(CAST(accel_g AS DECIMAL(10, 2)) AS STRING),
    CASE
      WHEN by_rule THEN ' g, above the 0.20 g alarm level'
      ELSE CONCAT(' g, above its normal band of under ', CAST(CAST(upper_bound AS DECIMAL(10, 2)) AS STRING), ' g (model)')
    END) AS headline,
  ts + INTERVAL '15' MINUTE AS expires_at,
  facility_id
FROM windowed
WHERE is_flag AND recent = 1;
