# AGENTS.md

Instructions for AI coding agents and contributors. `CLAUDE.md` imports this file (`@AGENTS.md`); it is a plain file, not a symlink, so it works in a Windows checkout.

Sound Response is a working demo project of a Confluent Streamhouse for a fictional Puget Sound emergency operations center: real hazards (USGS, NWS) and a simulated world with a scripted earthquake DRILL flow through Kafka and Flink SQL into Lightning Tables, streaming agents (Claude via Flink, tools over RTCE/MCP) dispatch crews, and a FastAPI + Leaflet console shows it. [README.md](./README.md) has the architecture and status, [docs/data-model.md](./docs/data-model.md) the tables and reply formats, [docs/runbook.md](./docs/runbook.md) deploy, drill and teardown. Built on confluentinc/quickstart-streamhouse (Apache-2.0; keep `LICENSE` and the README attribution).

## DRILL invariant

* `source` and `is_drill` are carried from `hazard_events` through every derived table and agent output; never drop them in a join or aggregation.
* When `is_drill` is true, an agent's reply is prefixed `DRILL:`. Everything simulated is labelled DRILL or SIMULATED in the UI and the data.
* Fictional names only for facilities, crews, shelters, sensors and organizations: no real agency, hospital, school or company anywhere. Real data is limited to the public hazard feeds; no real PII.
* No outbound notifications: agents write to Kafka topics and the console only.

## Flink and Lightning

* Joins, aggregations and enrichment run in Flink, not Lightning. The app reads through Lightning; agents read through RTCE/MCP. Flink output reaches Lightning at its once-a-minute commit.
* A Lightning query returns at most 200 rows whatever the `LIMIT`; OFFSET, COUNT and GROUP BY are rejected. Keep served windows under that, or page by key.
* Upsert tables keep an `updated_at`/`as_of` column and readers keep the newest row per key (`NEWEST_FIRST` in `scripts/setup_rtce.py`), because the `/query/v1alpha1` fallback can return every version.
* One statement per SQL file. Name every pipeline statement `sound-...`: `uv run status` counts only those.
* A table-creating statement reports done before the catalog or Lightning can use the table; `main.tf` waits 60 s (`terraform_data`) after each one. Keep that for new tables.
* Rejected in Confluent Flink: `CURRENT_TIMESTAMP` in an updating result, empty `ARRAY[]`, a nullable expression into a NOT NULL key, `CROSS JOIN LATERAL (SELECT <expr>)`, more than one `TO_CHANGELOG` per statement.

## Implementation rules

* `uv` for everything Python (`uv sync`, `uv run ...`); never bare `pip`.
* Windows must keep working (a reviewer may clone and run it there): `encoding="utf-8"` on every text `open`/`read_text`/`write_text`, `encoding="utf-8", errors="replace"` on `subprocess` calls that capture text, external tools via `processes.exe("name")`, and local processes through `scripts/processes.py` rather than `ps`, `lsof`, `kill` or `os.kill(pid, 0)`. Commands in docs and printed hints work in PowerShell or have an equivalent beside them.
* Data generators, the drill included, take a seed and a controllable clock.
* Deploy, reset, validate and teardown stay idempotent. Read existing resource names and conventions before changing Terraform; use targeted apply for targeted changes.
* No credentials in source, docs, sample output, screenshots or recordings (`credentials.env` is gitignored).
* Readable demo code over framework code; don't prompt for values the tooling can choose. Optimize for one person cloning the repo and running the demo cleanly; the workshop and attendee paths inherited from the upstream quickstart (deploying into an existing environment, coexisting deployments) are kept working but not extended. Business-readable names, no unexplained acronyms in the UI.
* New files and directories are kebab-case (Python modules snake_case). Markdown links to local files are relative. Add to an existing module before creating a directory; entry points live in [`pyproject.toml`](./pyproject.toml).

## Before merging

* `uv run pytest` and `uv run ruff check scripts tests` pass.
* The DRILL invariant holds for anything new, and the docs match the current SQL and app paths.
