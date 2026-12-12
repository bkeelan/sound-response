-- The model behind dispatch_agent: Claude through Confluent's managed provider (no API key of ours).
--
-- max_tokens is 4096 on purpose: the agent works its distances and shelter choice out in prose before it writes
-- the reply line, and 1024 stopped mid-reasoning with finish_reason "length" and no reply line at all. The
-- reply parser (44) only accepts a complete line ending in WHY=, so a truncated answer is dropped, not guessed.
--
-- IF NOT EXISTS keeps an existing model silently: to change a parameter, DROP MODEL and its agents first.
-- 'confluent.input_format' is not in the CREATE MODEL docs but the managed Claude models needed it.
CREATE MODEL IF NOT EXISTS dispatch_model
INPUT (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = 'anthropic.claude-sonnet-4-6',
  'confluent.input_format' = 'confluent-chat',
  'confluent.params.max_tokens' = '4096'
);
