-- One row per facility: its current risk and the event driving it. Every facility appears, OK included,
-- because the console draws all of them; hence a LEFT JOIN from facilities to the exposure rollup.
--
-- Risk (docs/data-model.md): HIGH for any HIGH exposure, or a LOW exposure on a criticality-1 facility;
-- WATCH for any other LOW exposure; else OK. 'NONE' exposures (events that expired, see 31) count as no
-- exposure, so the row falls back toward OK when the last event ends.
--
-- Risk comes from exposure alone: no other signal feeds the CASE that computes `risk` below.
--
-- facility_exposure is an upsert table, so the aggregate below reads it as a changelog: when an exposure
-- flips LOW -> NONE the old value is retracted and the group recomputes. The aggregates are retractable
-- (MAX / MIN keep per-group state), which is the cost of correct expiry; the state is one entry per
-- exposure row. No sql.state-ttl, same reason as 31 (a TTL would evict long-lived exposures).
--
-- Worst exposure and its event are found with one MAX over a packed string, 'rank|event_id|kind|source|detail',
-- rank 3 for a HIGH that carries a detail, 2 for any other HIGH and 1 for LOW (a sensor-raised HIGH outranks a plain
-- one so a competing HIGH with a higher-sorting event id cannot displace it and freeze the card without the reading): the string order picks the worst rank first, then an arbitrary but stable
-- event among ties. That keeps top_event_id, top_kind, source and top_detail consistent with each other, which
-- independent MAXes would not. Event ids must not contain '|'; USGS ids and NWS urn:oid ids do not, and neither does
-- a sensor headline (29), the one place `detail` comes from. A NULL detail is packed as '' because CONCAT_WS skips
-- NULL arguments and would shorten the string; NULLIF turns it back.
--
-- source / is_drill follow the top event (DRILL invariant). A facility with no active exposure has no
-- event, so it is source 'NONE' and is_drill FALSE; the console labels drill state from active rows only.
-- since is the earliest exposed_at among active exposures (NULL when OK), not the time of the last risk
-- change.
--
-- updated_at is what Lightning readers order by to find a facility's newest version: the later of the
-- facility's as_of and the newest Kafka record time ($rowtime) among its exposure rows. Exposure rows are
-- never deleted (an ended event is upserted to NONE), so that MAX only grows; a Flink sink writes ingestion
-- time by default, so it is wall-clock time.
--   Not CURRENT_TIMESTAMP: this table emits updates, and Flink rejects a non-deterministic column in an
--   updating result because a retraction would not reproduce the value it retracts.
--   The facility's as_of is safe to mix with record times only because facilities are written once, at the
--   drill seed, stamped with the drill start (wall time unless --now moves it). Crews and shelters are
--   different: the drill updates them on its own clock, which runs ahead of wall time at --speed above 1, so
--   zone_impact (33) reads their $rowtime instead.
CREATE OR ALTER MATERIALIZED TABLE facility_state (
  `key` STRING NOT NULL,
  `name` STRING,
  `type` STRING,
  lat DOUBLE,
  lon DOUBLE,
  nws_zone STRING,
  criticality INT,
  occupancy INT,
  risk STRING,
  top_event_id STRING,
  top_kind STRING,
  top_detail STRING,
  source STRING NOT NULL,
  is_drill BOOLEAN NOT NULL,
  since TIMESTAMP(3),
  updated_at TIMESTAMP(3),
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'key.format' = 'raw',
  'kafka.cleanup-policy' = 'compact',
  'value.format' = 'avro-registry'
)
START_MODE = FROM_BEGINNING
AS
WITH worst AS (
  SELECT
    facility_id,
    MAX(CASE exposure
      WHEN 'HIGH' THEN CONCAT_WS('|', CASE WHEN detail IS NOT NULL THEN '3' ELSE '2' END, event_id, COALESCE(kind, ''), source, COALESCE(detail, ''))
      WHEN 'LOW' THEN CONCAT_WS('|', '1', event_id, COALESCE(kind, ''), source, COALESCE(detail, ''))
    END) AS top,
    MIN(CASE WHEN exposure IN ('HIGH', 'LOW') THEN exposed_at END) AS since,
    MAX(CAST(`$rowtime` AS TIMESTAMP(3))) AS changed_at
  FROM facility_exposure /*+ OPTIONS('kafka.consumer.isolation-level' = 'read-uncommitted') */
  GROUP BY facility_id
)
SELECT
  f.`key`,
  f.`name`,
  f.`type`,
  f.lat,
  f.lon,
  f.nws_zone,
  f.criticality,
  f.occupancy,
  CASE
    WHEN SPLIT_INDEX(w.top, '|', 0) IN ('2', '3') THEN 'HIGH'
    WHEN SPLIT_INDEX(w.top, '|', 0) = '1' AND f.criticality = 1 THEN 'HIGH'
    WHEN SPLIT_INDEX(w.top, '|', 0) = '1' THEN 'WATCH'
    ELSE 'OK'
  END AS risk,
  SPLIT_INDEX(w.top, '|', 1) AS top_event_id,
  NULLIF(SPLIT_INDEX(w.top, '|', 2), '') AS top_kind,
  NULLIF(SPLIT_INDEX(w.top, '|', 4), '') AS top_detail,
  COALESCE(SPLIT_INDEX(w.top, '|', 3), 'NONE') AS source,
  COALESCE(SPLIT_INDEX(w.top, '|', 3) = 'SIMULATED', FALSE) AS is_drill,
  w.since,
  -- GREATEST is NULL if any argument is; the epoch stands in for a side with no time yet.
  GREATEST(
    COALESCE(f.as_of, CAST('1970-01-01 00:00:00' AS TIMESTAMP(3))),
    COALESCE(w.changed_at, CAST('1970-01-01 00:00:00' AS TIMESTAMP(3)))
  ) AS updated_at
FROM facilities f
LEFT JOIN worst w ON f.`key` = w.facility_id;
