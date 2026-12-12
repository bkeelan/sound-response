-- The agent's only tool: Lightning Tables through the Real-Time Context Engine (MCP). `rtce-connection` is
-- created by `uv run deploy` (scripts/setup_rtce.py AGENT_CONNECTION), not by Terraform.
--
-- queryData has its own 20 s limit, so request_timeout must stay above it or the tool call is abandoned
-- while the query is still running. getMetadata is allowed for the agent's own discovery but the prompt
-- tells it to skip it: the queries it needs arrive in the task.
CREATE TOOL IF NOT EXISTS rtce_context
USING CONNECTION `rtce-connection`
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'getMetadata,queryData',
  'request_timeout' = '30'
);
