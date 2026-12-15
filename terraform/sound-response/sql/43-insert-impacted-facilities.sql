-- facility_state is an upsert table whose rows return to OK and are retracted, so a plain filter on it would
-- delete an impacted row when the risk falls. TO_CHANGELOG turns each change into an append-only event, and the
-- GROUP BY then keeps the earliest HIGH per facility and event. MIN(updated_at) does not move when the facility
-- flips WATCH/HIGH again within the same event, so the row (and the dispatch) is not re-triggered; a new top
-- event gives a new key.
--
-- Only INSERT and UPDATE_AFTER are mapped; deletes are dropped. The columns are listed explicitly because
-- TO_CHANGELOG puts the op column and the PARTITION BY key first. An INSERT statement reads its sources from the
-- earliest offset (Confluent's default; sql/30 relies on it too), so a restart replays every HIGH; replayed rows carry
-- their original impacted_at, which scripts/drill.py ignores when it predates the run.
--
-- detail is the raising sensor's headline for the top event (31, 32), NULL for any other HIGH. MAX is only the
-- aggregate the GROUP BY needs: the value is fixed per (facility, top event) because it arrives in the same packed
-- string as the top event itself.
--
-- impacted_at is facility_state.updated_at (the exposure rows' Kafka time), not CURRENT_TIMESTAMP, which Flink
-- rejects in an updating result.
INSERT INTO impacted_facilities
SELECT
  COALESCE(`key`, '') || '>' || COALESCE(top_event_id, '') AS `key`,
  COALESCE(`key`, '') AS facility_id,
  COALESCE(top_event_id, '') AS event_id,
  MAX(`name`) AS `name`,
  MAX(`type`) AS `type`,
  MAX(lat) AS lat,
  MAX(lon) AS lon,
  MAX(criticality) AS criticality,
  MAX(occupancy) AS occupancy,
  COALESCE(source, 'NONE') AS source,
  COALESCE(is_drill, FALSE) AS is_drill,
  MIN(updated_at) AS impacted_at,
  MAX(top_detail) AS detail
FROM TO_CHANGELOG(
  input => TABLE facility_state PARTITION BY `key`,
  op_mapping => MAP['INSERT, UPDATE_AFTER', 'UPSERT']
)
WHERE risk = 'HIGH' AND top_event_id IS NOT NULL
GROUP BY `key`, top_event_id, source, is_drill;
