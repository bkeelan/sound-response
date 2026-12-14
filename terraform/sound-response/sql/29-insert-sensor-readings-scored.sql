-- Scores each bridge's acceleration against an ARIMA model trained on that bridge's own recent readings
-- (PARTITION BY the facility): a bridge's normal noise is its own, so one model per bridge.
--
-- by_ml is upward only: an anomaly AND actual_value above upper_bound. Once a spike enters the training window the
-- bounds widen and the return to normal can fall below lower_bound; a drop in shaking is not a hazard, and flagging it
-- would raise a second alert at the end of every episode.
-- by_rule (accel_g > 0.2 g) is the plain-threshold backstop, independent of the model, so a model that is still
-- warming up or has been widened by earlier shaking cannot hide a large reading. Both flags are kept so the console
-- and the flagging statement can say which one fired.
--
-- Warm-up: until minTrainingSize readings exist every output field is NULL, so by_ml is COALESCEd to FALSE and
-- forecast_value / upper_bound stay NULL. Starting parameters; the cloud tuning run settles them (and whether the
-- ROBUST variant fits better; it is Open Preview, so the GA function is used until then).
-- No joins in this SELECT: the OVER takes the append-only source table directly.
INSERT INTO sensor_readings_scored
WITH scored AS (
  SELECT
    `key` AS facility_id,
    ts,
    accel_g,
    source,
    is_drill,
    run_id,
    ML_DETECT_ANOMALIES(accel_g, ts, JSON_OBJECT(
      'minTrainingSize' VALUE 24,
      'maxTrainingSize' VALUE 120,
      'confidencePercentage' VALUE 99.9,
      'enableStl' VALUE FALSE))
    OVER (PARTITION BY `key` ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS r
  FROM structure_telemetry
)
SELECT
  facility_id,
  ts,
  accel_g,
  r.forecast_value AS forecast_value,
  r.upper_bound AS upper_bound,
  COALESCE(r.is_anomaly AND r.actual_value > r.upper_bound, FALSE) AS by_ml,
  COALESCE(accel_g > 0.2, FALSE) AS by_rule,
  source,
  is_drill,
  run_id
FROM scored;
