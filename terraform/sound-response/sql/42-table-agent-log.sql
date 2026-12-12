-- Per-iteration log AI_RUN_AGENT writes to (4th argument in 44): the only place tool calls, tool results and
-- failures of an agent run are visible. The schema is fixed by Confluent's streaming-agent monitoring docs
-- (all columns NOT NULL except metrics); do not add or rename columns.
CREATE TABLE IF NOT EXISTS dispatch_agent_log (
  `agent_name` STRING NOT NULL,
  `job_id` STRING NOT NULL,
  `request_id` STRING NOT NULL,
  `statement_name` STRING NOT NULL,
  `iteration` INT NOT NULL,
  `type` STRING NOT NULL,
  `data` STRING NOT NULL,
  `metrics` STRING
) WITH ('value.format' = 'avro-registry');
