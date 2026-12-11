# AGENTS.md

Instructions for AI coding agents and contributors working in this repository. `CLAUDE.md` imports this file (`@AGENTS.md`); it is a plain file, not a symlink, so it also works in a Windows checkout.

## Project mission

Sound Response is a hackathon demo of a Confluent Streamhouse for regional emergency operations in the Puget Sound area. The operator is a fictional regional emergency operations center. Real hazards (USGS earthquake GeoJSON, NWS alerts for Washington) and a simulated world (fictional facilities, crews, shelters, bridge sensors, and a scripted earthquake DRILL) flow into Kafka. Flink SQL computes facility exposure and risk; Lightning Tables serve current state; streaming agents (Claude via Flink Native Inference, with tools over the Real-Time Context Engine/MCP) dispatch crews, re-plan when conditions change, and write situation reports; a FastAPI + Leaflet dispatch console shows it. Built on the confluentinc/quickstart-streamhouse skeleton (Apache-2.0; keep `LICENSE` and the attribution in the README).

Status: in progress. `terraform/sound-response` holds the source tables, the Flink SQL for exposure, facility state and zone impact, and the Lightning Tables, not yet run end to end in Confluent Cloud. The streaming agents are not built yet.

## Lab

There is one lab, `sound-response`, whose Terraform root is `terraform/sound-response/` and which builds on `terraform/core`. `uv run deploy` applies `core` then `sound-response`, saves the Global API key for Lightning/RTCE reads, and creates the Flink connection `rtce-connection` that the agents' tools use. `uv run destroy` reverses it. `--environment env-xxxxx` deploys into an existing environment (saved as `TF_VAR_existing_environment_id`); everything then runs as the deploying user, and destroy keeps the environment. `--automated`/`--testing` are for bots, and `uv run destroy --testing` tears down with no prompts.

## DRILL invariant

* `hazard_events` carries `source` and `is_drill` columns. Both are carried through every derived table and every agent output; never drop them in a join or aggregation.
* When `is_drill` is true, an agent's reply is prefixed `DRILL:`.
* Use fictional names for every facility, crew, shelter, sensor, and organization. No real agency, hospital, school, or company names anywhere (code, data, docs, prompts, UI).
* Send no outbound notifications: agents write to Kafka topics and the console only. No email, SMS, webhook, or paging integrations.
* Label everything simulated as DRILL or SIMULATED in the UI and in the data.

## Technical boundaries

* Run joins, aggregations, enrichment, and complex computation in Flink, not Lightning Tables.
* Every Lightning query returns at most 200 rows, even with `LIMIT 500` or a filter, and OFFSET, COUNT, and GROUP BY are rejected. Keep a served window small enough that one query returns it, and page anything larger by key (`WHERE "key" > 'last' ORDER BY "key" LIMIT 200`).
* `/query/v1` returns only the latest row of each upsert key, as Confluent documents (measured: `facility_state` 120 rows for 120 keys after a full drill). The quickstart this repo is built on saw every version, apparently on `/query/v1alpha1`, which `scripts/lightning_client.py` still falls back to. So keep an `as_of`/`updated_at` column on upsert tables, read them `ORDER BY ... DESC`, and keep the first row per key (`NEWEST_FIRST` in `scripts/setup_rtce.py`): harmless on `/query/v1`, correct on the fallback.
* Real data is limited to public hazard feeds (USGS, NWS). Everything else is synthetic; no real PII.
* The app reads current state through Lightning Tables, and connected agents can query it through RTCE/MCP. Flink output reaches Lightning only at its once-a-minute commit.
* Keep secrets and internal material out of tracked files.

## Repository layout

* [`scripts/`](./scripts/) — a Python package: deploy/destroy, credential and Terraform helpers, RTCE and Lightning setup.
* [`terraform/core/`](./terraform/core/) — Confluent Cloud environment, cluster, Flink pool (capped at 10 CFU), service accounts, and keys.
* [`terraform/sound-response/`](./terraform/sound-response/) — the Sound Response pipeline (Flink SQL, models, agents). Separate root because its provider reads core's outputs.
* [`tests/`](./tests/) — pytest suites.

Entry points are defined in [`pyproject.toml`](./pyproject.toml) (`uv run deploy`, `uv run destroy`, `uv run setup-rtce`, ...). Add to an existing module before creating a new directory.

## Implementation rules

* Use `uv` for everything Python (`uv sync`, `uv run ...`); never bare `pip`.
* Keep Windows working (workshop users run this on Windows): pass `encoding="utf-8"` to every text `open`/`read_text`/`write_text` and `encoding="utf-8", errors="replace"` to `subprocess` calls that capture text; start external tools as `processes.exe("name")`; and check, stop, or detach local processes through `scripts/processes.py` rather than `ps`, `lsof`, `kill`, or `os.kill(pid, 0)`.
* Commands in docs and printed hints must work in Windows PowerShell too, or have a Windows equivalent next to them.
* Every data generator must accept a seed and controllable clock (the scripted drill included).
* Provide idempotent deploy, reset, validate, and teardown paths.
* Keep external integrations behind adapters so the core scenario can run deterministically.
* Store no credentials in source, docs, sample output, terminal history, screenshots, or recordings. `credentials.env` is gitignored.
* Prefer readable demo code over generalized framework code. Optimize for a clean first run, not maximal configurability; don't prompt for values the tooling can choose itself.
* Use business-readable names for topics, tables, fields, agents, and actions. Avoid unexplained acronyms in UI.
* In markdown, link to other local files with relative paths.
* Name new files and directories kebab-case (Python modules excepted: snake_case). No spaces, parentheses, or uppercase.
* Before changing Terraform, connectors, or deployment configuration, read existing resource names, environment variables, credentials handling, and naming conventions. Use targeted Terraform apply for targeted changes.

## Validation checklist

Before merging a change:

* Do the docs match the current SQL and app paths?
* Does the app read through Lightning Tables and the connected agent through RTCE/MCP?
* Do `source` and `is_drill` survive every derived table, and do agent replies carry the `DRILL:` prefix when `is_drill` is true?
* Can the demo run without a fragile third-party dependency?
* Can someone outside the core team deploy and understand it from the README?
* `uv run pytest` and `uv run ruff check scripts tests` pass.
