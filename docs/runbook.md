# Runbook: deploy, run the drill, verify, tear down

One pass from an empty Confluent Cloud account to a verified 40-minute drill on the console, then back to nothing. Run every command from the repo root. The commands are written to work in Windows PowerShell too.

Everything here is DRILL / SIMULATED data except the two public hazard feeds: the U.S. Geological Survey (USGS) earthquake feed and National Weather Service (NWS) alerts. Drill times are written T+3:00, three minutes after the drill starts.

## 0. Before you start

- Prerequisites and SSO login: [Prerequisites](#prerequisites) below.
- Billing: note your credit balance (Billing & payment in the Confluent console). A deployment bills while it exists; see [Clean up and cost](#clean-up-and-cost). One deploy, a 40-minute drill and teardown (about 1.5 h) used about $12 of credit in the 2026-12-11 run.
- Delete any leftover Sound Response environment you don't want. Deploy refuses to create a second one (see [Deploy fails](#deploy-fails)).
- Make the Confluent CLI fast (WSL or any machine with a long `PATH`). The CLI scans every `PATH` directory for plugins on every call. With the Windows `PATH` mounted in WSL, that makes every call, and so `uv run status`, slow. Turn plugin discovery off once (reversible; it only disables CLI plugins):

  ```shell
  confluent configuration update disable_plugins true
  ```

### Prerequisites

1. A [Confluent Cloud](https://cnfl.io/learnwithcflt) account with a payment method, so deploy can create your cluster. Add one under **[Billing & payment](https://confluent.cloud/settings/billing/payment)** → **Payment details and contacts** → **Add credit card / bank account**. Free credit is used first. Don't create a cluster: deploy does.
2. [Git](https://git-scm.com), [uv](https://github.com/astral-sh/uv), [Terraform](https://github.com/hashicorp/terraform), and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/overview.html).

    <details>
    <summary>for Mac</summary>

    No Homebrew yet? Install it from [brew.sh](https://brew.sh) first.

    ```bash
    brew install git uv
    brew tap hashicorp/tap
    brew install hashicorp/tap/terraform
    brew install --cask confluent-cli
    ```

    </details>

    <details>
    <summary>for Windows</summary>

    1. Open **PowerShell**: Start menu → type **PowerShell** → **Windows PowerShell**.
    2. Install the tools. If winget asks you to accept its terms, enter `Y`.

        ```powershell
        winget install --id Git.Git -e --scope user --source winget
        winget install --id astral-sh.uv -e --source winget
        winget install --id Hashicorp.Terraform -e --source winget
        winget install --id ConfluentInc.Confluent-CLI -e --source winget
        ```

    3. Close PowerShell and open a new window.
    4. When you clone the repo later, do it in your user folder (where PowerShell opens), not OneDrive or Documents. Long paths break the install.

    **Problems?**

    - **`winget` is not recognized:** install [App Installer](https://apps.microsoft.com/detail/9NBLGGH4NNS1) from the Microsoft Store, then open a new PowerShell window.
    - **winget fails with `0x8a15000f` (Data required by the source is missing):** run `Add-AppxPackage -Path https://cdn.winget.microsoft.com/cache/source.msix`, then run the installs again.
    - **winget is blocked on your laptop:** install [Git](https://git-scm.com/downloads/win), [uv](https://docs.astral.sh/uv/getting-started/installation/), [Terraform](https://developer.hashicorp.com/terraform/install), and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html) from their download pages. Unzip Terraform and the Confluent CLI into one folder, move `confluent.exe` out of its `confluent` subfolder into that folder, add the folder to your `Path` (Start menu → **Edit environment variables for your account**), then open a new PowerShell window.
    - **Windows on Arm** (Surface Pro X, Copilot+ PCs): after you `cd sound-response`, run `uv venv --python cpython-3.12-windows-x86_64-none` once.

    </details>

## 1. Deploy

```shell
git clone https://github.com/bkeelan/sound-response.git
cd sound-response
confluent login       # only if you signed up to Confluent Cloud with SSO
uv run deploy         # about 50 resources: cluster, Flink pool, pipeline, agents, Lightning Tables
```

Deploy prints the cost reminder and applies `terraform/core` (environment, Standard cluster, Flink compute pool capped at 20 CFU (a CFU is Confluent's unit of Flink compute), service accounts, keys). It saves the Global API key to `credentials.env` and creates the `rtce-connection` Flink connection to the Real-Time Context Engine (RTCE), which the agent's tool uses. Then it applies `terraform/sound-response` from [main.tf](../terraform/sound-response/main.tf):

- the eight source tables and the hazard normalizer (sql/20 to 30);
- scored bridge sensor readings and the sensor hazards they raise (sql/29), facility exposure, facility state and zone impact (sql/31 to 33);
- eleven Lightning Tables (the source topics except `hazard_raw` and `structure_telemetry`, plus `sensor_readings_scored`, `facility_state`, `zone_impact`, `dispatches` and `sitreps`);
- the dispatch agent: model, MCP tool, agent log and `CREATE AGENT` (sql/40 to 42), the crew ranking and request tables (sql/43) and the statement that calls the agent (sql/44);
- the shelter-full re-plan (sql/45 to 47);
- the situation-report agent: `CREATE AGENT`, the `sitrep_triggers` and `sitrep_requests` tables, `sitreps` and the statement that calls the agent (sql/48 and 49), independent of the dispatch pipeline.

Flink runs 40 statements in all (31 `confluent_flink_statement` resources in main.tf, two of them `for_each`). The pool is capped at 20 CFU because at 10 the agent statement stayed PENDING on a fresh deploy.

Expect eighteen 60 s pauses in the Terraform output, one after each table-creating statement. A table-creating Flink statement reports success before the catalog or the Real-Time Context Engine can serve the table, so the waits are deliberate.

A good result is: `All deployments completed successfully` and `Flink connection 'rtce-connection' reaches RTCE`.

### Deploy fails

| What you see | Do this |
| --- | --- |
| A served table (`confluent_rtce_topic.served[...]`) fails with `provisioning status is FAILED: no error_message provided by the API` | Run `uv run deploy` again. Don't destroy first. The rerun replaces the failed resource and runs the 60 s wait before it again. |
| `Table (or view) ... does not exist` or `Internal error occurred` on a statement that reads a new table | Same: rerun `uv run deploy`. The table exists by then. If it fails twice in the same place, the 60 s wait before it is too short. |
| `The Flink connection to RTCE was not created` | Rerun `uv run deploy`, or `uv run setup-rtce` for only that step. |
| `This account already has a Sound Response environment: <name> (<env-id>)` | Delete the leftover in the console and rerun. To reuse it, run `uv run deploy --environment env-xxxxx`. |

Rerunning deploy from the checkout that made the environment is an update, never a second environment. To create another on purpose, pass `--allow-second-environment`.

## 2. Check the deployment

```shell
uv run status
```

Each check prints as it finishes. A healthy deployment shows ✓ on every row except `agents`, which reads `? unknown` because the Confluent CLI cannot list Flink agents yet. That means the environment, cluster and compute pool are up, the source topics are 8/8, the `sound-*` Flink statements are RUNNING or COMPLETED with none FAILED, and the Lightning tables are 11/11 ACTIVE. The pipeline has 40 `sound-...` statements; none should stay PENDING at the 20 CFU pool cap. A statement that stays PENDING is waiting for compute: see the pool cap in section 1. Every row comes from a Confluent CLI call, so turn off CLI plugin discovery (section 0) first. The Lightning listing can take a minute.

## 3. Start the feeds

Start the real feeds before the drill, in a terminal of its own, and leave them running for the whole drill (one poll a minute). Without them nothing reaches `hazard_raw`, the console shows no real hazards, and Stream Lineage shows no real-feed producer:

```shell
uv run hazard-ingest
```

Optional: keep a log of each terminal. Create the folder once (Bash: `mkdir -p tmp/logs`; PowerShell: `New-Item -ItemType Directory -Force tmp\logs`), then append `2>&1 | tee tmp/logs/<name>.log` to a command (PowerShell: `2>&1 | Tee-Object tmp\logs\<name>.log`). `tmp/` is gitignored. The console prints a failed Lightning read or a failed decision (the HTTP 502 the browser shows) with its traceback, so its log is where to look when a click fails.

If an earlier drill ran against this deployment, run `uv run drill --drill --reset` first. Leftover drill rows change the counts. After a reset, the facilities are gone and `/api/state` returns nothing until the next seed.

The expected counts in section 5 assume no real alert or quake touches the fictional facilities. To check before T+0, seed the world without the drill, wait two minutes for Flink and Lightning, then start the console (section 4) and run the checks in section 6:

```shell
uv run drill --drill --seed-only   # facilities, crews and shelters only; the drill re-seeds them at T+0
```

You want 120 facilities OK and every zone at 0 / 0 / 0. If a real hazard is live, some counts are higher and the affected zones show `source` MIXED.

## 4. Run the drill at speed 1

Second terminal, the console. Leave it open at <http://127.0.0.1:8000>:

```shell
uv run console
```

Third terminal, the drill at real time (40 minutes):

```shell
uv run drill --drill --auto-accept
```

`--auto-accept` moves crews the way EOC staff would: for each facility's newest card it accepts the recommended crew, or the alternate if that crew is busy. The console's Accept and Reject buttons write the decision of EOC staff to the `decisions` topic as a record of what was decided.

Start the drill only after the agents' `dispatches` Lightning Table is ACTIVE. At startup, `--auto-accept` checks once that it can read that table. If it can't, crews follow the nearest-crew rule for the whole run and ignore the agents' cards. So the startup output must not contain `cannot read dispatches`. If it does, press Ctrl-C, run `uv run drill --drill --reset`, and start again once the table is ACTIVE.

Use `--speed 1` (the default) for anything you measure. At `--speed 60` the whole drill runs in about 40 s, which is too fast for the once-a-minute commits to Lightning. If you stop the drill (Ctrl-C), continue it with `uv run drill --drill --resume`.

## 5. Expected state per checkpoint

Stored risk values are OK, WATCH and HIGH; the console shows them as Normal, Elevated and High ([data model](data-model.md#derived-tables-flink)).

These are facility risk counts from `facility_state` and the zone rows from `zone_impact`, for the default seed (42). The T+3, T+10 and T+40 risk counts were observed in the 2026-12-11 cloud drill and matched an offline computation exactly; the 2026-12-12 drill saw 23 HIGH at the first quake and a peak of 27, before the bridge sensor was in the drill. The 2026-12-14 drill, with the Driftwood Bridge sensor, saw 24 HIGH at the first quake and a peak of 28 (the table below). The 0:00 to 3:00 and 15:30 rows are computed offline. Allow a minute or two after each beat for Flink's commit and Lightning to catch up.

The agent rows are from the 2026-12-12 cloud drill (first quake 20:45:04 UTC, aftershock 20:52:04). A facility turned HIGH 1.8 s after the first quake and 2.8 s after the aftershock ("about 2 to 3 seconds"). A zone's situation report was written 1 min 36 s to 1 min 39 s after the first quake (WAZ317's second report 2 min 41 s after the aftershock). A card was written 2 min 32 s to 6 min 5 s after its facility turned HIGH for the first quake (median 4 min 44 s, 23 cards) and 3 min 36 s to 4 min 7 s for the second (median 3 min 52 s, 5 cards). The re-planned cards came 1 min 35 s to 1 min 50 s after `shelter_inventory.as_of` showed S-02 full (20:57:34 UTC, the first row with 0 spaces), which is the drill's scripted fill at T+15:30, "under two minutes". The console shows each of these up to a minute later, at Lightning's next commit. The final `dispatches` table held 62 rows: 56 OFFERED and 6 SUPERSEDED.

Which facilities a re-plan touches depends on which shelters the agent chose, so the 3 is what the 2026-12-12 run saw (the run before saw 4), not a fixed count.

| T+ | Beat | HIGH | WATCH | OK | Zones (HIGH / WATCH / people exposed) | Drill banner |
| --- | --- | --- | --- | --- | --- | --- |
| 0:00 to 3:00 | seeded, no quake yet (empty before T+0 unless you ran `--seed-only`) | 0 | 0 | 120 | all 0 / 0 / 0 | off |
| 3:00 | M6.1 near Tacoma | 24 | 36 | 60 | WAZ316 18 / 21 / 4574, WAZ309 5 / 8 / 2017, WAZ317 1 / 7 / 2586, other five 0 / 0 / 0 | on |
| about 5:30 to 9:10 | cards for the 23 T+3 facilities (46 crew options), each labelled DRILL | unchanged | | | | on |
| about 4:35 to 4:38 | situation reports, one per zone with High facilities: WAZ316 (18 High), WAZ309 (4) and WAZ317 (1), each starting `DRILL:` | unchanged | | | | on |
| 10:00 | M5.4 near Olympia | 28 | 37 | 55 | WAZ317 5 / 8 / 3950, others as at 3:00 | on |
| about 12:40 | WAZ317's report is rewritten for 5 High | unchanged | | | | on |
| about 13:40 to 14:10 | cards for 5 facilities whose top event is now the M5.4 (10 options; F-080 gets its second card) | unchanged | | | | on |
| 15:30 | shelter S-02 reaches 0 spaces | unchanged | | | WAZ316 `shelter_spaces` drops | on |
| about 17:00 to 17:20 | the cards that sent people to S-02 are re-planned: 3 facilities, 6 options SUPERSEDED, replaced by `#R1` cards on other shelters | unchanged | | | | on |
| 40:00 | both quakes expire (the facilities return to OK about 30 s later) | 0 | 0 | 120 | all 0 / 0 / 0 | off |

The counts include both risk rules. At T+3 there are 24 HIGH: 14 facilities have HIGH exposure (three of them bridges), 9 Critical (priority 1) facilities have only LOW exposure but are still HIGH, and the outer-ring bridge F-097 (Driftwood Bridge) is HIGH because its own sensor reading was flagged. That rule lives in [`terraform/sound-response/sql/32-facility-state.sql`](../terraform/sound-response/sql/32-facility-state.sql). Distance alone gives 14, which is what `tests/test_facilities.py` counts.

HIGH ids at T+3: F-036, F-039, F-043, F-051, F-055, F-057, F-058, F-060, F-061, F-062, F-063, F-064, F-065, F-068, F-069, F-070, F-071, F-072, F-077, F-080, F-088, F-092, F-093, F-097. At T+10 add F-078, F-079, F-082, F-083. These ids and counts are from the 2026-12-14 recording; the 2026-12-12 drill had the same ids without F-097.

Eight facilities are exposed by both quakes: F-078, F-079, F-080, F-082, F-083, F-086, F-087 and F-096. At T+10 their `top_event_id` changes from the first quake's event id to the second's. Event ids end in the run id, the drill start to the second in UTC (`DRILL-QUAKE-1-20260115T180000`), so a second drill on the same deployment gets its own rows and cards.

### What EOC staff see

- **Zone briefings**, above the cards: each zone's live counts (High, Elevated, occupants, open shelter spaces or "no shelter in zone") and the situation-report agent's newest report with the time it was written. A zone's report appears about 1.5 minutes after its first facility turns High, plus up to a minute for Lightning.
- **Zone focus**: click a zone name and the map fits that zone's High facilities and outlines its cards. Esc releases it.
- **Needs attention**, one line per zone, hidden when nothing is open: High facilities without a recommendation yet, cards awaiting a decision, and occupants beyond the open shelter spaces. Right after the quake the first item shows every High facility, and it falls as the cards arrive.
- **Accept**: the click writes an `ACCEPT` to the `decisions` topic. The console reads decisions back (`/api/decisions`), so the card leaves "Awaiting decision" and still shows it as decided after a page reload. In the 2026-12-12 drill EOC staff recorded 8 Accepts between 12:59:43 and 13:17:53 PST.

### Known limit: one report per zone per quake

`zone_impact` can jump from 0 to 18 High in one update, and `sitrep_triggers` counts only the highest level that update crosses (1, 2, 4, 8 or 16). So WAZ316 gets one report, not one at each level. WAZ317 gets two because the aftershock lifts it from 1 to 5 High. A second drill on the same deployment reaches the same trigger keys and writes no new reports ([sql/48-insert-sitrep-triggers.sql](../terraform/sound-response/sql/48-insert-sitrep-triggers.sql)).

### Replay the recorded drill offline

No cloud account is needed. `uv run console --fake data/drill-replay` shows one moment of the 2026-12-12 drill (T+36, after the re-plan). `uv run console --fake data/drill-timeline` plays the same drill forward from 10 seconds before the first quake to T+35:51, at 10x by default (about 3.5 minutes; `--speed 20` halves that), then holds the last frame. The status line names the drill minute on show, e.g. "Offline replay of a recorded drill — T+12:30 of 35:51, 10x — not live", and "end of recording" once it holds. The clock starts at the page's first request; restart the console to watch again. Accepts and Rejects go to `tmp/decisions.jsonl` as in the static replay, and the card says "Recorded locally (DRILL, offline replay, not sent to crews)". The console binds to 127.0.0.1 and has no login; keep it that way.

To generate the drill's input data without a cloud account (without Flink every facility stays Normal and there are no cards or reports):

```shell
uv run drill --drill --dry-run tmp/drill-dry-run   # one JSONL file per topic
uv run console --fake tmp/drill-dry-run
```

To rebuild the timeline, take a `uv run snapshot tmp/snaps/HHMMSS` every 30 seconds or so through a cloud drill (folder names in local wall time) and one `uv run snapshot tmp/snaps/final` after it, whose `decisions.jsonl` supplies EOC staff's decisions, then run this on one line (in PowerShell too):

```shell
uv run python -m scripts.drill_timeline tmp/snaps data/drill-timeline --date 2026-12-12 --utc-offset -8 --first 124454 --last 132055 --decisions tmp/snaps/final/decisions.jsonl
```

Each table's file stores a row once with the first and last frame it was served in (`from`, `to`), and `timeline.json` lists the frames' UTC times; frame N serves exactly the rows the snapshot held.

## 6. Verify

### From the console's API (what the 2026-12-11 checks used)

With `uv run console` running:

```shell
uv run python -c "import collections, requests; rows = requests.get('http://127.0.0.1:8000/api/state').json(); print(len(rows), collections.Counter(r['risk'] for r in rows))"
uv run python -c "import requests; [print(z['nws_zone'], z['facilities_high'], z['facilities_watch'], z['people_exposed']) for z in requests.get('http://127.0.0.1:8000/api/zones').json()]"
uv run python -c "import requests; print(sorted(r['facility_id'] for r in requests.get('http://127.0.0.1:8000/api/state').json() if r['risk'] == 'HIGH'))"
```

Compare the output with the table in section 5:

- The first command prints 120 and the count for each risk level.
- The second prints 8 lines, one per zone.
- The third prints the HIGH ids listed in section 5.

Then, from about T+6:00, `/api/sitreps` returns one report per zone (three in the 2026-12-12 drill: WAZ316, WAZ309, WAZ317), and after you accept a card `/api/decisions` returns that `dispatch_id` with `ACCEPT`:

```shell
uv run python -c "import requests; [print(s['nws_zone'], s['report']) for s in requests.get('http://127.0.0.1:8000/api/sitreps').json()]"
uv run python -c "import requests; print(requests.get('http://127.0.0.1:8000/api/decisions').json())"
```

### Change a table's columns

Tables are created with `CREATE TABLE IF NOT EXISTS`, so a new column reaches only a fresh deploy. The `structure_telemetry` columns `source`, `is_drill` and `run_id` and the `hazard_events` column `facility_id` are examples: an environment deployed before they were added keeps the old tables, so run `uv run destroy` and deploy again (the same commands work in PowerShell).

### Edit an agent's prompt

`CREATE AGENT IF NOT EXISTS` keeps an existing agent and ignores the new prompt, and a running INSERT keeps the old definition ([sql/42](../terraform/sound-response/sql/42-agent-dispatch.sql) and [sql/48](../terraform/sound-response/sql/48-agent-sitrep.sql) say so). So drop the agent, then re-apply with the statement that calls it replaced. Do it between drills. For the situation-report agent, after editing sql/48:

```shell
uv run python -c "from pathlib import Path; Path('tmp').mkdir(exist_ok=True); Path('tmp/drop-agent.sql').write_text('DROP AGENT sitrep_agent;', encoding='utf-8')"
uv run flink-sql tmp/drop-agent.sql --yes
terraform -chdir=terraform/sound-response plan -replace=confluent_flink_statement.insert_sitreps
terraform -chdir=terraform/sound-response apply -replace=confluent_flink_statement.insert_sitreps
```

Check the plan first: every resource it replaces should be a `sitrep` one (the edited sql/48 replaces the agent statement, the flag replaces the INSERT that calls it). Running `DROP AGENT` a second time fails as a `cli-...` statement in `uv run status`; that row is outside the pipeline and harmless. This sequence was used on 2026-12-12; the new prompt showed in the next reports.

The dispatch agent works the same way with `DROP AGENT dispatch_agent;`, an edited sql/42, and `-replace` for `confluent_flink_statement.insert_dispatches` and `confluent_flink_statement.insert_replanned_dispatches` (both call it). That variant has not been run.

## 7. Reset, pause, tear down

Stop `hazard-ingest` and the console with Ctrl-C first.

```shell
uv run drill --drill --reset   # tombstone every record the drill wrote, ready for another run
uv run stop                    # pause: stop every RUNNING Flink statement (the cluster still bills)
uv run status                  # confirm nothing is RUNNING
uv run destroy                 # down: nothing bills afterwards
```

`destroy` asks twice. Answer `y` to "Are you sure you want to proceed?". Then it asks "Also delete saved credentials in credentials.env?". Answer `N` (the default) to keep the file for the next deploy, or `y` to delete it.

After `destroy`, check the Confluent console: no environment, cluster, compute pool, API keys or service accounts left. If you deployed with `--environment env-xxxxx`, destroy keeps that environment.

### Clean up and cost

A deployment bills while it exists; the cost of the 2026-12-11 session is in section 0. Prices are on the Confluent Cloud price list; none are quoted here.

| State | What is billed |
| --- | --- |
| Running | Flink statements and the compute pool (per CFU-hour, where a CFU is Confluent's unit of Flink compute; the pool is capped at 20 CFU), plus the Kafka cluster. |
| Paused (`uv run stop`) | The Kafka cluster still bills; Flink statement compute does not. |
| Down (`uv run destroy`) | Nothing. |

`uv run deploy` prints this reminder before Terraform runs.

## 8. Developer tools

### Real hazard feeds: one poll without producing

```shell
uv run hazard-ingest --once --dry-run tmp/hazard-dry-run
```

Makes one poll and writes `hazard_raw.jsonl` into that folder without producing anything. NWS requires a `User-Agent` header; the poller sends `sound-response-demo (contact: see repo)`, and you should put your own contact there (`USER_AGENT` in [`scripts/hazard_ingest.py`](../scripts/hazard_ingest.py)) if you run it for long. Keep it to one poll per minute (the default; the poller refuses `--interval` below 30 seconds). Seen ids are remembered in `tmp/hazard_ingest.state.json`, so a restart does not re-emit them.

### Drill options

```shell
uv run drill --drill --with-road                # add the simulated road closure at T+25:00 on the drill clock
```

`--speed`, `--seed-only` and `--resume` are described in sections 3 and 4. `--sensor-only` writes just the bridge telemetry and the sensor expiry rows, with no quakes, crews or shelters, for iterating on the sensor path at a high `--speed`. Without `--drill` the command prints a banner and exits. `--seed` and `--now` set the seed and the start of the drill clock. The timeline is in [the data model](data-model.md#drill-clock).

### Capture your own replay snapshot

```shell
uv run snapshot tmp/snap-t16      # reads the deployed Lightning Tables, as uv run console does
uv run console --fake tmp/snap-t16
```

`snapshot` sends the console's own queries and writes one `<table>.jsonl` per table, so the replay shows what the live console showed at that moment. It writes nothing to Kafka. Use a new directory for each capture; on the drill clock, T+3:30, T+10:30, T+16 and T+40 cover the High, aftershock, re-plan and expiry states.

### Test the producers against a local broker

A local Kafka broker and Schema Registry (Docker Compose) test the producers (`drill`, `hazard-ingest` and the console's decisions writer) for serialization, key-format and schema-registration bugs without spending credit.

```shell
docker compose up -d       # Kafka on localhost:9092, Schema Registry on localhost:8081
uv run local-topics        # create the 8 source topics, 1 partition each
uv run local-smoke         # produce with --local, read every topic back, print a table
docker compose down -v     # stop and delete the broker's data
```

Add `--local` (or set `SOUND_RESPONSE_LOCAL=1`; in PowerShell `$env:SOUND_RESPONSE_LOCAL = "1"`) to `uv run drill`, `uv run hazard-ingest` or `uv run console --fake DIR` to produce to the local broker. Flink, Lightning Tables and the agents cannot run locally, so a schema or key mismatch against the Flink DDL still only shows up on Confluent Cloud.

### Run Flink SQL from the terminal

```shell
uv run flink-sql my-query.sql   # SELECT/SHOW/DESCRIBE run; CREATE/DROP/INSERT/ALTER ask first (or pass --yes)
```

Statements end with `;`. A line like `SET 'sql.snapshot.mode' = 'now';` applies to the statements after it. Statements run as the pipeline's service account, are named `cli-<timestamp>-<n>`, and any still running when the command ends is deleted so it stops billing; a pipeline you want to keep belongs in Terraform.
